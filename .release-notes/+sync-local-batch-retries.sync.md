Local failures while applying a certified value now discard buffered values from the replaced sync request. When
the queue cannot admit a response, sync releases the unbuffered suffix for retry and keeps accepted values. This
lets catch-up resume after a temporary application failure without restarting the node.
