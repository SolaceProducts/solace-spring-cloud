package com.solace.spring.cloud.stream.binder.inbound.acknowledge;

import com.solace.spring.cloud.stream.binder.util.ErrorQueueInfrastructure;
import com.solace.spring.cloud.stream.binder.util.ErrorQueueRepublishCorrelationKey;
import com.solace.spring.cloud.stream.binder.util.FlowReceiverContainer;
import com.solace.spring.cloud.stream.binder.util.MessageContainer;
import com.solace.spring.cloud.stream.binder.util.SolaceErrorMessageHandler;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.JCSMPFactory;
import org.junit.jupiter.api.Test;
import org.springframework.integration.IntegrationMessageHeaderAccessor;
import org.springframework.integration.acks.AcknowledgmentCallback;
import org.springframework.messaging.support.ErrorMessage;
import org.springframework.messaging.support.MessageBuilder;

import java.util.List;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ErrorQueueFailurePropagationTest {
	@Test
	void errorHandlerPassesFailureToEveryMessageInBatch() {
		ErrorQueueInfrastructure infrastructure = mock(ErrorQueueInfrastructure.class);
		FlowReceiverContainer flow = mock(FlowReceiverContainer.class);
		MessageContainer first = mock(MessageContainer.class);
		MessageContainer second = mock(MessageContainer.class);
		when(first.getMessage()).thenReturn(JCSMPFactory.onlyInstance().createMessage(BytesXMLMessage.class));
		when(second.getMessage()).thenReturn(JCSMPFactory.onlyInstance().createMessage(BytesXMLMessage.class));
		ErrorQueueRepublishCorrelationKey firstKey = mock(ErrorQueueRepublishCorrelationKey.class);
		ErrorQueueRepublishCorrelationKey secondKey = mock(ErrorQueueRepublishCorrelationKey.class);
		RuntimeException failure = new RuntimeException("batch failed");
		when(infrastructure.createCorrelationKey(first, flow, failure)).thenReturn(firstKey);
		when(infrastructure.createCorrelationKey(second, flow, failure)).thenReturn(secondKey);
		AcknowledgmentCallback batch = new JCSMPBatchAcknowledgementCallback(List.of(
				new JCSMPAcknowledgementCallback(first, flow, infrastructure),
				new JCSMPAcknowledgementCallback(second, flow, infrastructure)));

		new SolaceErrorMessageHandler().handleMessage(new ErrorMessage(failure,
				MessageBuilder.withPayload("batch")
						.setHeader(IntegrationMessageHeaderAccessor.ACKNOWLEDGMENT_CALLBACK, batch).build()));

		verify(firstKey).handleError();
		verify(secondKey).handleError();
	}

	@Test
	void manualRejectionHasNoFailure() {
		ErrorQueueInfrastructure infrastructure = mock(ErrorQueueInfrastructure.class);
		FlowReceiverContainer flow = mock(FlowReceiverContainer.class);
		MessageContainer message = mock(MessageContainer.class);
		when(message.getMessage()).thenReturn(JCSMPFactory.onlyInstance().createMessage(BytesXMLMessage.class));
		ErrorQueueRepublishCorrelationKey key = mock(ErrorQueueRepublishCorrelationKey.class);
		when(infrastructure.createCorrelationKey(message, flow, null)).thenReturn(key);
		new JCSMPAcknowledgementCallback(message, flow, infrastructure)
				.acknowledge(AcknowledgmentCallback.Status.REJECT);
		verify(key).handleError();
	}
}
