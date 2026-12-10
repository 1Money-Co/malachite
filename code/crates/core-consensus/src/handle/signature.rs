use crate::prelude::*;

use crate::types::ConsensusMsg;
use crate::wal_replay_index::{votes_diverge, RecordKind};

pub async fn verify_signature<Ctx>(
    co: &Co<Ctx>,
    signed_msg: SignedMessage<Ctx, ConsensusMsg<Ctx>>,
    validator: &Ctx::Validator,
) -> Result<bool, Error<Ctx>>
where
    Ctx: Context,
{
    let valid = perform!(co,
        Effect::VerifySignature(signed_msg, validator.public_key().clone(), Default::default()),
        Resume::SignatureValidity(valid) => valid
    );

    Ok(valid)
}

/// Reuse a matching recorded vote, reject a conflict, or ask the signer for a new vote.
/// `Ok(None)` means the signer declined or could not answer.
pub async fn sign_vote<Ctx>(
    co: &Co<Ctx>,
    state: &mut State<Ctx>,
    vote: Ctx::Vote,
) -> Result<Option<SignedVote<Ctx>>, Error<Ctx>>
where
    Ctx: Context,
{
    if let Some(recorded) = checked_recorded_vote(state, &vote)? {
        return Ok(Some(recorded.clone()));
    }

    let signed_vote = perform!(co,
        Effect::SignVote(vote, Default::default()),
        Resume::SignedVote(signed_vote) => signed_vote
    );
    if let Some(signed) = &signed_vote {
        state.replay_index.insert_vote(signed);
    }
    Ok(signed_vote)
}

/// Check the bare vote before deriving an extension or performing any signing effects.
pub(super) fn checked_recorded_vote<'a, Ctx: Context>(
    state: &'a State<Ctx>,
    vote: &Ctx::Vote,
) -> Result<Option<&'a SignedVote<Ctx>>, Error<Ctx>> {
    let Some(recorded) = state.replay_index.recorded_vote(vote) else {
        return Ok(None);
    };

    let kind = RecordKind::of_vote(vote.vote_type());

    if votes_diverge::<Ctx>(vote, &recorded.message) {
        error!(
            %kind,
            height = %vote.height(),
            round = %vote.round(),
            derived = ?vote,
            recorded = ?recorded.message,
            "Vote conflicts with the validator’s recorded signing choice"
        );

        return Err(Error::ReplayDivergence(kind, vote.height(), vote.round()));
    }

    info!(
        %kind,
        height = %vote.height(),
        round = %vote.round(),
        "Reusing the vote recorded in the write-ahead log"
    );

    Ok(Some(recorded))
}

/// Sign a proposal, or learn that the signer did not.
///
/// `Ok(None)` has the same meaning as on [`sign_vote`]: the caller must not fail, it makes no
/// proposal for this round.
pub async fn sign_proposal<Ctx>(
    co: &Co<Ctx>,
    proposal: Ctx::Proposal,
) -> Result<Option<SignedProposal<Ctx>>, Error<Ctx>>
where
    Ctx: Context,
{
    let signed_proposal = perform!(co,
        Effect::SignProposal(proposal, Default::default()),
        Resume::SignedProposal(signed_proposal) => signed_proposal
    );

    Ok(signed_proposal)
}

/// Record that the signer declined, so replay knows this fact.
///
/// Without the record, a later replay could not reproduce the abstention from the log, and its
/// correctness would depend on the determinism of the (remote) signer.
async fn record_abstention<Ctx>(
    co: &Co<Ctx>,
    height: Ctx::Height,
    kind: RecordKind,
    round: Round,
) -> Result<(), Error<Ctx>>
where
    Ctx: Context,
{
    debug!(%kind, %height, %round, "Recording the abstention in the write-ahead log");

    perform!(
        co,
        Effect::WalAppend(height, Input::Abstained(kind, round), Default::default())
    );

    Ok(())
}

/// Honor a replayed abstention on the initial attempt. A later retry calls [`sign_vote`]
/// directly so a recovered signer can cast the pending vote under the same signing guard.
pub async fn sign_or_replay_vote<Ctx>(
    co: &Co<Ctx>,
    state: &mut State<Ctx>,
    vote: Ctx::Vote,
) -> Result<Option<SignedVote<Ctx>>, Error<Ctx>>
where
    Ctx: Context,
{
    if state.is_replaying_wal()
        && state.replay_index.recorded_vote(&vote).is_none()
        && state.replay_index.abstained_vote(&vote)
    {
        debug!(height = %vote.height(), round = %vote.round(), "Replaying a recorded vote abstention");
        return Ok(None);
    }

    let (height, round) = (vote.height(), vote.round());
    let kind = RecordKind::of_vote(vote.vote_type());
    let signed_vote = sign_vote(co, state, vote).await?;
    if signed_vote.is_none() {
        record_abstention(co, height, kind, round).await?;
        if state.is_replaying_wal() {
            state.replay_index.insert_abstention(kind, round);
        }
    }
    Ok(signed_vote)
}

/// Sign a proposal, unless the write-ahead log already holds the proposal we made for this
/// `(height, round)` — in which case publish that one instead.
///
/// Like [`sign_vote`], this guard remains active throughout the height.
pub async fn sign_or_replay_proposal<Ctx>(
    co: &Co<Ctx>,
    state: &mut State<Ctx>,
    proposal: Ctx::Proposal,
) -> Result<Option<SignedProposal<Ctx>>, Error<Ctx>>
where
    Ctx: Context,
{
    let Some(recorded) = state.replay_index.recorded_proposal(&proposal) else {
        if state.is_replaying_wal() && state.replay_index.abstained_proposal(&proposal) {
            debug!(
                height = %proposal.height(),
                round = %proposal.round(),
                "Replaying an abstention recorded in the write-ahead log"
            );

            return Ok(None);
        }

        let (height, round) = (proposal.height(), proposal.round());
        let signed_proposal = sign_proposal(co, proposal).await?;

        if signed_proposal.is_none() {
            // This is a _live_ abstention: the signer refused, or could not answer.
            record_abstention(co, height, RecordKind::Proposal, round).await?;
            if state.is_replaying_wal() {
                state
                    .replay_index
                    .insert_abstention(RecordKind::Proposal, round);
            }
        } else if let Some(signed) = &signed_proposal {
            state.replay_index.insert_proposal(signed);
        }

        return Ok(signed_proposal);
    };

    if proposal != recorded.message {
        error!(
            height = %proposal.height(),
            round = %proposal.round(),
            derived = ?proposal,
            recorded = ?recorded.message,
            "Proposal conflicts with the validator’s recorded signing choice"
        );

        return Err(Error::ReplayDivergence(
            RecordKind::Proposal,
            proposal.height(),
            proposal.round(),
        ));
    }

    info!(
        height = %proposal.height(),
        round = %proposal.round(),
        "Reusing the proposal recorded in the write-ahead log"
    );

    Ok(Some(recorded.clone()))
}

pub async fn verify_commit_certificate<Ctx>(
    co: &Co<Ctx>,
    certificate: CommitCertificate<Ctx>,
    validator_set: Ctx::ValidatorSet,
    threshold_params: ThresholdParams,
) -> Result<Result<(), CertificateError<Ctx>>, Error<Ctx>>
where
    Ctx: Context,
{
    let result = perform!(co,
        Effect::VerifyCommitCertificate(certificate, validator_set, threshold_params, Default::default()),
        Resume::CertificateValidity(result) => result
    );

    Ok(result)
}

pub async fn verify_extended_commit_certificate<Ctx>(
    co: &Co<Ctx>,
    certificate: ExtendedCommitCertificate<Ctx>,
    validator_set: Ctx::ValidatorSet,
    threshold_params: ThresholdParams,
    vote_extension_policy: VoteExtensionPolicy,
) -> Result<Result<(), CertificateError<Ctx>>, Error<Ctx>>
where
    Ctx: Context,
{
    let result = perform!(co,
        Effect::VerifyExtendedCommitCertificate(certificate, validator_set, threshold_params, vote_extension_policy, Default::default()),
        Resume::CertificateValidity(result) => result
    );

    Ok(result)
}

pub async fn verify_polka_certificate<Ctx>(
    co: &Co<Ctx>,
    certificate: PolkaCertificate<Ctx>,
    validator_set: Ctx::ValidatorSet,
    threshold_params: ThresholdParams,
) -> Result<Result<(), CertificateError<Ctx>>, Error<Ctx>>
where
    Ctx: Context,
{
    let result = perform!(co,
        Effect::VerifyPolkaCertificate(certificate, validator_set, threshold_params, Default::default()),
        Resume::CertificateValidity(result) => result
    );

    Ok(result)
}

pub async fn verify_round_certificate<Ctx>(
    co: &Co<Ctx>,
    certificate: RoundCertificate<Ctx>,
    validator_set: Ctx::ValidatorSet,
    threshold_params: ThresholdParams,
) -> Result<Result<(), CertificateError<Ctx>>, Error<Ctx>>
where
    Ctx: Context,
{
    let result = perform!(co,
        Effect::VerifyRoundCertificate(certificate, validator_set, threshold_params, Default::default()),
        Resume::CertificateValidity(result) => result
    );

    Ok(result)
}
