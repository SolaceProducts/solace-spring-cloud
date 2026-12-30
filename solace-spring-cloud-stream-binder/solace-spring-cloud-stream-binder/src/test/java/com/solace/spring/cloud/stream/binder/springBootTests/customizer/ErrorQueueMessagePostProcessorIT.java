package com.solace.spring.cloud.stream.binder.springBootTests.customizer;

import com.solace.spring.cloud.stream.binder.messaging.ErrorQueueMessagePostProcessor;
import com.solace.spring.cloud.stream.binder.test.util.SimpleJCSMPEventHandler;
import com.solace.test.integration.testcontainer.PubSubPlusContainer;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.ConsumerFlowProperties;
import com.solacesystems.jcsmp.DeliveryMode;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.TextMessage;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.messaging.Message;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestContext;
import org.springframework.test.context.TestExecutionListeners;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.support.AbstractTestExecutionListener;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = ErrorQueueMessagePostProcessorIT.Config.class)
@DirtiesContext
@TestExecutionListeners(listeners = ErrorQueueMessagePostProcessorIT.BrokerCleanup.class,
		mergeMode = TestExecutionListeners.MergeMode.MERGE_WITH_DEFAULTS)
class ErrorQueueMessagePostProcessorIT {
	private static final PubSubPlusContainer BROKER = new PubSubPlusContainer();
	private static final String TOPIC = "hook-test/" + UUID.randomUUID();
	private static final String ERROR_QUEUE = "hook-test-error-" + UUID.randomUUID();
	private static final CompletableFuture<Throwable> FAILURE = new CompletableFuture<>();

	static {
		BROKER.start();
	}

	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry) {
		registry.add("solace.java.host", () -> BROKER.getOrigin(PubSubPlusContainer.Port.SMF));
		registry.add("spring.cloud.function.definition", () -> "fail");
		registry.add("spring.cloud.stream.bindings.fail-in-0.destination", () -> TOPIC);
		registry.add("spring.cloud.stream.bindings.fail-in-0.group", () -> "hook-test");
		registry.add("spring.cloud.stream.bindings.fail-in-0.consumer.max-attempts", () -> 1);
		registry.add("spring.cloud.stream.solace.bindings.fail-in-0.consumer.auto-bind-error-queue", () -> true);
		registry.add("spring.cloud.stream.solace.bindings.fail-in-0.consumer.error-queue-name-expression",
				() -> "'" + ERROR_QUEUE + "'");
	}

	static class BrokerCleanup extends AbstractTestExecutionListener {
		@Override
		public int getOrder() {
			return 100;
		}

		@Override
		public void afterTestClass(TestContext testContext) {
			BROKER.stop();
		}
	}

	@Test
	void applicationBeanCustomizesBinderPublishedMessage() throws Exception {
		JCSMPProperties properties = new JCSMPProperties(BROKER.getHost(),
				BROKER.getMappedPort(PubSubPlusContainer.Port.SMF.getInternalPort()),
				BROKER.getAdminUsername(), BROKER.getAdminPassword(), null);
		JCSMPSession session = JCSMPFactory.onlyInstance().createSession(properties);
		session.connect();
		try {
			FlowReceiver receiver = session.createFlow(null, new ConsumerFlowProperties()
					.setEndpoint(JCSMPFactory.onlyInstance().createQueue(ERROR_QUEUE)).setStartState(true));
			try {
				TextMessage input = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
				input.setText("test");
				input.setDeliveryMode(DeliveryMode.PERSISTENT);
				session.getMessageProducer(new SimpleJCSMPEventHandler())
						.send(input, JCSMPFactory.onlyInstance().createTopic(TOPIC));
				BytesXMLMessage output = receiver.receive(10000);
				assertThat(output).isNotNull();
				assertThat(output.getProperties().getString("customMetadata")).isEqualTo("from application");
				assertThat(FAILURE.get(10, TimeUnit.SECONDS)).hasRootCauseMessage("processing failed");
			} finally {
				receiver.close();
			}
		} finally {
			session.closeSession();
		}
	}

	@TestConfiguration
	static class Config {
		@Bean
		Consumer<Message<?>> fail() {
			return message -> { throw new IllegalStateException("processing failed"); };
		}

		@Bean
		ErrorQueueMessagePostProcessor errorQueueMessagePostProcessor() {
			return (received, outgoing, failure) -> {
				outgoing.getProperties().putString("customMetadata", "from application");
				if (failure != null) {
					FAILURE.complete(failure);
				}
			};
		}
	}
}
