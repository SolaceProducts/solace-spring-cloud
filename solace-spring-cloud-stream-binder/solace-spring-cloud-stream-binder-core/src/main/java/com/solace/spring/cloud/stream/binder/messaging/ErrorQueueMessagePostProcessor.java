package com.solace.spring.cloud.stream.binder.messaging;

import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.JCSMPException;
import org.jspecify.annotations.Nullable;

/**
 * Customizes the outgoing copy of a failed message before an error queue publish attempt.
 * A single bean of this type is used by the binder. Implementations must be thread-safe,
 * must not block, and must not mutate the received message. The binder always publishes
 * the copy as a guaranteed message and controls its correlation key and destination.
 * <p>
 * The outgoing copy's user properties map is a shallow copy of the received message's
 * properties. Replacing or adding top-level entries is safe, but nested maps and streams
 * are shared with the received message and must not be modified in place; put a new
 * nested map or stream instead.
 */
@FunctionalInterface
public interface ErrorQueueMessagePostProcessor {
	/**
	 * Customize the copy. The failure is unavailable for explicit acknowledgments and may
	 * be a wrapper exception; for a batch it describes the batch rather than one message.
	 * A thrown exception causes the publish attempt to fail and follow the binder's normal
	 * error queue retry and requeue policy.
	 *
	 * @param receivedMessage the original received JCSMP message
	 * @param errorQueueMessage the outgoing copy; its properties map is a shallow copy
	 * @param failure the processing failure, if available
	 * @throws JCSMPException if the message cannot be customized
	 */
	void postProcess(BytesXMLMessage receivedMessage, BytesXMLMessage errorQueueMessage,
					 @Nullable Throwable failure) throws JCSMPException;
}
