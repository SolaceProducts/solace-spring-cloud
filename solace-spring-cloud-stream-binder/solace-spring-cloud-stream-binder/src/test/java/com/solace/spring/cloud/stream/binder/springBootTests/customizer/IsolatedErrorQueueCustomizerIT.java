package com.solace.spring.cloud.stream.binder.springBootTests.customizer;

import com.solace.spring.cloud.stream.binder.SolaceMessageChannelBinder;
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
import org.springframework.cloud.stream.binder.BinderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.messaging.Message;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestContext;
import org.springframework.test.context.TestExecutionListeners;
import org.springframework.test.context.support.AbstractTestExecutionListener;

import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = IsolatedErrorQueueCustomizerIT.Config.class)
@DirtiesContext
@TestExecutionListeners(listeners = IsolatedErrorQueueCustomizerIT.BrokerCleanup.class,
		mergeMode = TestExecutionListeners.MergeMode.MERGE_WITH_DEFAULTS)
class IsolatedErrorQueueCustomizerIT {
	private static final PubSubPlusContainer BROKER = new PubSubPlusContainer();
	private static final String TOPIC = "isolated-hook/" + UUID.randomUUID();
	private static final String ERROR_QUEUE = "isolated-hook-error-" + UUID.randomUUID();

	static {
		BROKER.start();
	}

	@DynamicPropertySource
	static void properties(DynamicPropertyRegistry registry) {
		registry.add("spring.cloud.stream.binders.isolated.type", () -> "solace");
		registry.add("spring.cloud.stream.binders.isolated.environment.solace.java.host",
				() -> BROKER.getOrigin(PubSubPlusContainer.Port.SMF));
		registry.add("spring.cloud.function.definition", () -> "fail");
		registry.add("spring.cloud.stream.bindings.fail-in-0.binder", () -> "isolated");
		registry.add("spring.cloud.stream.bindings.fail-in-0.destination", () -> TOPIC);
		registry.add("spring.cloud.stream.bindings.fail-in-0.group", () -> "isolated-hook");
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
	void binderCustomizerConfiguresIsolatedBinder() throws Exception {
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
				assertThat(output.getProperties().getString("customMetadata")).isEqualTo("isolated binder");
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
		BinderCustomizer errorQueueCustomizer() {
			return (binder, binderName) -> {
				if ("isolated".equals(binderName) && binder instanceof SolaceMessageChannelBinder solaceBinder) {
					solaceBinder.setErrorQueueMessagePostProcessor(
							(received, outgoing, failure) ->
									outgoing.getProperties().putString("customMetadata", "isolated binder"));
				}
			};
		}
	}
}
