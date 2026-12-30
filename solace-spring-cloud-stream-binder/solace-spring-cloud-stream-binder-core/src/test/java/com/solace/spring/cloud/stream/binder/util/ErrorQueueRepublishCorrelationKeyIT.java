package com.solace.spring.cloud.stream.binder.util;

import com.solace.spring.boot.autoconfigure.SolaceJavaAutoConfiguration;
import com.solace.spring.cloud.stream.binder.properties.SolaceConsumerProperties;
import com.solace.test.integration.junit.jupiter.extension.PubSubPlusExtension;
import com.solace.test.integration.semp.v2.SempV2Api;
import com.solace.test.integration.semp.v2.config.model.ConfigMsgVpnQueue;
import com.solacesystems.jcsmp.Consumer;
import com.solacesystems.jcsmp.ConsumerFlowProperties;
import com.solacesystems.jcsmp.EndpointProperties;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.Queue;
import com.solacesystems.jcsmp.SDTMap;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.DeliveryMode;
import com.solacesystems.jcsmp.Topic;
import com.solacesystems.jcsmp.XMLMessageProducer;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.solace.spring.cloud.stream.binder.test.util.RetryableAssertions.retryAssert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringJUnitConfig(classes = SolaceJavaAutoConfiguration.class,
		initializers = ConfigDataApplicationContextInitializer.class)
@ExtendWith(PubSubPlusExtension.class)
public class ErrorQueueRepublishCorrelationKeyIT {
	private Queue errorQueue;
	private XMLMessageProducer producer;
	private JCSMPSessionProducerManager producerManager;
	private String producerManagerKey;
	private final AtomicReference<FlowReceiverContainer> flowReceiverContainerReference = new AtomicReference<>();
	private ErrorQueueInfrastructure errorQueueInfrastructure;

	private static final Logger LOGGER = LoggerFactory.getLogger(ErrorQueueRepublishCorrelationKeyIT.class);

	@BeforeEach
	public void setUp(JCSMPSession jcsmpSession) throws Exception {
		producerManagerKey = UUID.randomUUID().toString();
		DefaultSolaceSessionManager defaultSolaceSessionManager = Mockito.mock(
				DefaultSolaceSessionManager.class);
		Mockito.when(defaultSolaceSessionManager.getSession()).thenReturn(jcsmpSession);

		producerManager = new JCSMPSessionProducerManager(
				defaultSolaceSessionManager);
		producer = producerManager.get(producerManagerKey);

		errorQueueInfrastructure = Mockito.spy(new ErrorQueueInfrastructure(producerManager, producerManagerKey,
				RandomStringUtils.randomAlphanumeric(20), new SolaceConsumerProperties()));
		errorQueue = JCSMPFactory.onlyInstance().createQueue(errorQueueInfrastructure.getErrorQueueName());
		jcsmpSession.provision(errorQueue, new EndpointProperties(), JCSMPSession.WAIT_FOR_CONFIRM);
	}

	@Test
	void postProcessorPreservesMetadataAcrossBrokerReplay(JCSMPSession session, Queue durableQueue) throws Exception {
		Topic topic = JCSMPFactory.onlyInstance().createTopic("error-hook/" + UUID.randomUUID());
		session.addSubscription(durableQueue, topic, JCSMPSession.WAIT_FOR_CONFIRM);
		FlowReceiverContainer source = createFlowReceiverContainer(session, durableQueue);
		FlowReceiverContainer errorQueueFlow = new FlowReceiverContainer(session, errorQueue, false,
				new EndpointProperties(), new ConsumerFlowProperties());
		errorQueueFlow.bind();
		RuntimeException failure = new RuntimeException("processing failed");
		errorQueueInfrastructure = new ErrorQueueInfrastructure(producerManager, producerManagerKey,
				errorQueue.getName(), new SolaceConsumerProperties(), (received, outgoing, cause) -> {
					assertThat(cause).isSameAs(failure);
					if (received.getDestination() instanceof Topic originalTopic) {
						outgoing.getProperties().putString("originalPublishTopic", originalTopic.getName());
					}
					if (!outgoing.getProperties().containsKey("failureId")) {
						outgoing.getProperties().putString("failureId", "failure-123");
					}
				});
		try {
			TextMessage message = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
			message.setText("test");
			message.setDeliveryMode(DeliveryMode.PERSISTENT);
			SDTMap initialProperties = JCSMPFactory.onlyInstance().createMap();
			initialProperties.putString("originalPublishTopic", "stale/topic");
			message.setProperties(initialProperties);
			producer.send(message, topic);
			MessageContainer first = source.receive(5000);
			assertThat(first).isNotNull();
			assertThat(first.getMessage().getDestination()).isInstanceOf(Topic.class);
			new ErrorQueueRepublishCorrelationKey(errorQueueInfrastructure, first, source, failure).handleError();
			MessageContainer errorCopy = errorQueueFlow.receive(10000);
			assertThat(errorCopy).isNotNull();
			assertThat(errorCopy.getMessage().getProperties().getString("originalPublishTopic"))
					.isEqualTo(topic.getName());
			assertThat(errorCopy.getMessage().getProperties().getString("failureId")).isEqualTo("failure-123");

			BytesXMLMessage replay = JCSMPFactory.onlyInstance().createMessage(errorCopy.getMessage());
			producer.send(replay, durableQueue);
			errorQueueFlow.acknowledge(errorCopy);
			MessageContainer second = source.receive(10000);
			assertThat(second).isNotNull();
			assertThat(second.getMessage().getDestination()).isInstanceOf(Queue.class);
			new ErrorQueueRepublishCorrelationKey(errorQueueInfrastructure, second, source, failure).handleError();
			MessageContainer replayedError = errorQueueFlow.receive(10000);
			assertThat(replayedError).isNotNull();
			assertThat(replayedError.getMessage().getProperties().getString("originalPublishTopic"))
					.isEqualTo(topic.getName());
			assertThat(replayedError.getMessage().getProperties().getString("failureId")).isEqualTo("failure-123");
			errorQueueFlow.acknowledge(replayedError);
		} finally {
			errorQueueFlow.unbind();
			session.removeSubscription(durableQueue, topic, JCSMPSession.WAIT_FOR_CONFIRM);
		}
	}

	@AfterEach
	public void tearDown(JCSMPSession jcsmpSession) throws Exception {
		if (producer != null) {
			producer.close();
		}

		Optional.ofNullable(flowReceiverContainerReference.getAndSet(null))
				.map(FlowReceiverContainer::getFlowReceiverReference)
				.map(FlowReceiverContainer.FlowReceiverReference::get)
				.ifPresent(Consumer::close);

		if (jcsmpSession != null && !jcsmpSession.isClosed()) {
			jcsmpSession.deprovision(errorQueue, JCSMPSession.WAIT_FOR_CONFIRM);
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	public void testHandleSuccess(boolean isDurable, JCSMPSession jcsmpSession, Queue durableQueue) throws Exception {
		Queue queue = isDurable ? durableQueue : jcsmpSession.createTemporaryQueue();
		FlowReceiverContainer flowReceiverContainer = createFlowReceiverContainer(jcsmpSession, queue);

		producer.send(JCSMPFactory.onlyInstance().createMessage(TextMessage.class), queue);
		MessageContainer messageContainer = flowReceiverContainer.receive(5000);
		ErrorQueueRepublishCorrelationKey key = createKey(messageContainer, flowReceiverContainer);

		key.handleSuccess();
		assertTrue(messageContainer.isAcknowledged());
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	public void testHandleSuccessStale(boolean isDurable, JCSMPSession jcsmpSession, Queue durableQueue)
			throws Exception {
		Queue queue = isDurable ? durableQueue : jcsmpSession.createTemporaryQueue();
		FlowReceiverContainer flowReceiverContainer = createFlowReceiverContainer(jcsmpSession, queue);

		producer.send(JCSMPFactory.onlyInstance().createMessage(TextMessage.class), queue);
		MessageContainer messageContainer = Mockito.spy(flowReceiverContainer.receive(5000));
		flowReceiverContainer.unbind();
		ErrorQueueRepublishCorrelationKey key = createKey(messageContainer, flowReceiverContainer);

		assertThrows(SolaceAcknowledgmentException.class, key::handleSuccess);
		assertEquals(0, key.getErrorQueueDeliveryAttempt());
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	public void testHandleError(boolean isDurable, JCSMPSession jcsmpSession, Queue durableQueue, SempV2Api sempV2Api)
			throws Exception {
		String vpnName = (String) jcsmpSession.getProperty(JCSMPProperties.VPN_NAME);
		Queue queue = isDurable ? durableQueue : jcsmpSession.createTemporaryQueue();
		FlowReceiverContainer flowReceiverContainer = createFlowReceiverContainer(jcsmpSession, queue);

		producer.send(JCSMPFactory.onlyInstance().createMessage(TextMessage.class), queue);
		MessageContainer messageContainer = flowReceiverContainer.receive(5000);
		ErrorQueueRepublishCorrelationKey key = createKey(messageContainer, flowReceiverContainer);

		key.handleError();

		Mockito.verify(errorQueueInfrastructure, Mockito.times(1)).send(messageContainer, key);
		assertEquals(1, key.getErrorQueueDeliveryAttempt());
		validateNumEnqueuedMessages(vpnName, queue, 0, sempV2Api);
		validateNumEnqueuedMessages(vpnName, errorQueue, 1, sempV2Api);
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	public void testHandleErrorRetry(boolean isDurable, JCSMPSession jcsmpSession, Queue durableQueue,
									 SempV2Api sempV2Api) throws Exception {
		String vpnName = (String) jcsmpSession.getProperty(JCSMPProperties.VPN_NAME);
		Queue queue = isDurable ? durableQueue : jcsmpSession.createTemporaryQueue();
		FlowReceiverContainer flowReceiverContainer = createFlowReceiverContainer(jcsmpSession, queue);

		producer.send(JCSMPFactory.onlyInstance().createMessage(TextMessage.class), queue);
		MessageContainer messageContainer = flowReceiverContainer.receive(5000);
		ErrorQueueRepublishCorrelationKey key = createKey(messageContainer, flowReceiverContainer);

		Mockito.doAnswer(invocation -> {
			if (key.getErrorQueueDeliveryAttempt() < errorQueueInfrastructure.getMaxDeliveryAttempts()) {
				throw new Exception("Test");
			} else {
				return invocation.callRealMethod();
			}
		}).when(errorQueueInfrastructure).send(messageContainer, key);

		key.handleError();

		int maxDeliveryAttempts = Math.toIntExact(errorQueueInfrastructure.getMaxDeliveryAttempts());
		Mockito.verify(errorQueueInfrastructure, Mockito.times(maxDeliveryAttempts)).send(messageContainer, key);
		assertEquals(maxDeliveryAttempts, key.getErrorQueueDeliveryAttempt());
		validateNumEnqueuedMessages(vpnName, queue, 0, sempV2Api);
		validateNumEnqueuedMessages(vpnName, errorQueue, 1, sempV2Api);
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	public void testHandleErrorAsyncRetry(boolean isDurable, JCSMPSession jcsmpSession, Queue durableQueue,
										  SempV2Api sempV2Api) throws Exception {
		String vpnName = (String) jcsmpSession.getProperty(JCSMPProperties.VPN_NAME);
		Queue queue = isDurable ? durableQueue : jcsmpSession.createTemporaryQueue();
		FlowReceiverContainer flowReceiverContainer = createFlowReceiverContainer(jcsmpSession, queue);

		producer.send(JCSMPFactory.onlyInstance().createMessage(TextMessage.class), queue);
		MessageContainer messageContainer = flowReceiverContainer.receive(5000);
		ErrorQueueRepublishCorrelationKey key = createKey(messageContainer, flowReceiverContainer);

		LOGGER.info("Shutting down ingress for queue {}", errorQueue.getName());
		sempV2Api.config().updateMsgVpnQueue(new ConfigMsgVpnQueue().ingressEnabled(false), vpnName,
				errorQueue.getName(), null, null);
		retryAssert(() -> assertFalse(sempV2Api.monitor()
				.getMsgVpnQueue(vpnName, errorQueue.getName(), null)
				.getData()
				.isIngressEnabled()));

		CountDownLatch latch = new CountDownLatch(1);
		Mockito.doAnswer(invocation -> {
			if (key.getErrorQueueDeliveryAttempt() == errorQueueInfrastructure.getMaxDeliveryAttempts()) {
				LOGGER.info("Starting ingress for queue {}", errorQueue.getName());
				sempV2Api.config().updateMsgVpnQueue(new ConfigMsgVpnQueue().ingressEnabled(true),
						vpnName, errorQueue.getName(), null, null);
				retryAssert(() -> assertTrue(sempV2Api.monitor()
						.getMsgVpnQueue(vpnName, errorQueue.getName(), null)
						.getData()
						.isIngressEnabled()));
				latch.countDown();
			}

			return invocation.callRealMethod();
		}).when(errorQueueInfrastructure).send(messageContainer, key);

		key.handleError();
		assertTrue(latch.await(1, TimeUnit.MINUTES));

		int maxDeliveryAttempts = Math.toIntExact(errorQueueInfrastructure.getMaxDeliveryAttempts());
		Mockito.verify(errorQueueInfrastructure, Mockito.times(maxDeliveryAttempts)).send(messageContainer, key);
		assertEquals(maxDeliveryAttempts, key.getErrorQueueDeliveryAttempt());
		validateNumEnqueuedMessages(vpnName, queue, 0, sempV2Api);
		validateNumEnqueuedMessages(vpnName, errorQueue, 1, sempV2Api);
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	public void testHandleErrorRequeueFallback(boolean isDurable, JCSMPSession jcsmpSession, Queue durableQueue,
													   SempV2Api sempV2Api) throws Exception {
		String vpnName = (String) jcsmpSession.getProperty(JCSMPProperties.VPN_NAME);
		Queue queue = isDurable ? durableQueue : jcsmpSession.createTemporaryQueue();
		FlowReceiverContainer flowReceiverContainer = createFlowReceiverContainer(jcsmpSession, queue);

		producer.send(JCSMPFactory.onlyInstance().createMessage(TextMessage.class), queue);
		MessageContainer messageContainer = flowReceiverContainer.receive(5000);
		ErrorQueueRepublishCorrelationKey key = createKey(messageContainer, flowReceiverContainer);

		Mockito.doThrow(new JCSMPException("test")).when(errorQueueInfrastructure).send(messageContainer, key);

		key.handleError();

		int maxDeliveryAttempts = Math.toIntExact(errorQueueInfrastructure.getMaxDeliveryAttempts());
		Mockito.verify(errorQueueInfrastructure, Mockito.times(maxDeliveryAttempts)).send(messageContainer, key);
		assertEquals(maxDeliveryAttempts, key.getErrorQueueDeliveryAttempt());
		validateNumEnqueuedMessages(vpnName, errorQueue, 0, sempV2Api);

		//Assert: Message re-queued on main queue, for both durable and non-durable queue
		validateNumEnqueuedMessages(vpnName, queue, 1, sempV2Api);

		//Assert: No rebind
		retryAssert(() -> assertEquals((Long) 1L, sempV2Api.monitor()
				.getMsgVpnQueue(vpnName, queue.getName(), null)
				.getData()
				.getBindSuccessCount()));
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	public void testHandleErrorRequeueFallbackFail(boolean isDurable, JCSMPSession jcsmpSession, Queue durableQueue,
			SempV2Api sempV2Api) throws Exception {
		String vpnName = (String) jcsmpSession.getProperty(JCSMPProperties.VPN_NAME);
		Queue queue = isDurable ? durableQueue : jcsmpSession.createTemporaryQueue();
		FlowReceiverContainer flowReceiverContainer = createFlowReceiverContainer(jcsmpSession, queue);

		producer.send(JCSMPFactory.onlyInstance().createMessage(TextMessage.class), queue);
		MessageContainer messageContainer = flowReceiverContainer.receive(5000);
		ErrorQueueRepublishCorrelationKey key = createKey(messageContainer, flowReceiverContainer);

		Mockito.doThrow(new JCSMPException("test")).when(errorQueueInfrastructure).send(messageContainer, key);
		Mockito.doThrow(new SolaceAcknowledgmentException("test", null)).when(flowReceiverContainer)
				.requeue(messageContainer);

		assertThrows(SolaceAcknowledgmentException.class, key::handleError);

		int maxDeliveryAttempts = Math.toIntExact(errorQueueInfrastructure.getMaxDeliveryAttempts());
		Mockito.verify(errorQueueInfrastructure, Mockito.times(maxDeliveryAttempts)).send(messageContainer, key);
		Mockito.verify(flowReceiverContainer, Mockito.times(1)).requeue(messageContainer);

		assertEquals(maxDeliveryAttempts, key.getErrorQueueDeliveryAttempt());
		validateNumEnqueuedMessages(vpnName, errorQueue, 0, sempV2Api);
		validateNumEnqueuedMessages(vpnName, queue, 1, sempV2Api);
		retryAssert(() -> assertEquals((Long) 1L, sempV2Api.monitor()
				.getMsgVpnQueue(vpnName, queue.getName(), null)
				.getData()
				.getBindSuccessCount()));
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	public void testHandleErrorStale(boolean isDurable, JCSMPSession jcsmpSession, Queue durableQueue)
			throws Exception {
		Queue queue = isDurable ? durableQueue : jcsmpSession.createTemporaryQueue();
		FlowReceiverContainer flowReceiverContainer = createFlowReceiverContainer(jcsmpSession, queue);

		producer.send(JCSMPFactory.onlyInstance().createMessage(TextMessage.class), queue);
		MessageContainer messageContainer = Mockito.spy(flowReceiverContainer.receive(5000));
		Mockito.when(messageContainer.isStale()).thenReturn(true);
		ErrorQueueRepublishCorrelationKey key = createKey(messageContainer, flowReceiverContainer);

		assertThrows(IllegalStateException.class, key::handleError);
		assertEquals(0, key.getErrorQueueDeliveryAttempt());
	}

	private FlowReceiverContainer createFlowReceiverContainer(JCSMPSession jcsmpSession, Queue queue)
			throws JCSMPException {
		if (flowReceiverContainerReference.compareAndSet(null, Mockito.spy(new FlowReceiverContainer(
				jcsmpSession,
				JCSMPFactory.onlyInstance().createQueue(queue.getName()),
				false,
				new EndpointProperties(),
				new ConsumerFlowProperties())))) {
			flowReceiverContainerReference.get().bind();
		}
		return flowReceiverContainerReference.get();
	}

	private ErrorQueueRepublishCorrelationKey createKey(MessageContainer messageContainer,
														FlowReceiverContainer flowReceiverContainer) {
		return new ErrorQueueRepublishCorrelationKey(errorQueueInfrastructure,
				messageContainer,
				flowReceiverContainer);
	}

	private void validateNumEnqueuedMessages(String vpnName, Queue queue, int expectedCount, SempV2Api sempV2Api)
			throws InterruptedException {
		retryAssert(() -> assertThat(sempV2Api.monitor()
				.getMsgVpnQueueMsgs(vpnName, queue.getName(), null, null, null, null)
				.getData())
				.hasSize(expectedCount));
	}
}
