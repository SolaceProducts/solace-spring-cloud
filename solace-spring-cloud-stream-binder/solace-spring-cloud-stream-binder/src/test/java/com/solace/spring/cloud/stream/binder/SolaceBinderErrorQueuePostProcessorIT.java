package com.solace.spring.cloud.stream.binder;

import com.solace.spring.boot.autoconfigure.SolaceJavaAutoConfiguration;
import com.solace.spring.cloud.stream.binder.properties.SolaceConsumerProperties;
import com.solace.spring.cloud.stream.binder.test.junit.extension.SpringCloudStreamExtension;
import com.solace.spring.cloud.stream.binder.test.spring.ConsumerInfrastructureUtil;
import com.solace.spring.cloud.stream.binder.test.spring.SpringCloudStreamContext;
import com.solace.spring.cloud.stream.binder.test.util.SolaceTestBinder;
import com.solace.test.integration.junit.jupiter.extension.PubSubPlusExtension;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.ConsumerFlowProperties;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPSession;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.cloud.stream.binder.Binding;
import org.springframework.cloud.stream.binder.ExtendedConsumerProperties;
import org.springframework.cloud.stream.binder.PollableSource;
import org.springframework.cloud.stream.config.BindingProperties;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.MessageChannel;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringJUnitConfig(classes = SolaceJavaAutoConfiguration.class,
		initializers = ConfigDataApplicationContextInitializer.class)
@ExtendWith(PubSubPlusExtension.class)
@ExtendWith(SpringCloudStreamExtension.class)
public class SolaceBinderErrorQueuePostProcessorIT {
	@ParameterizedTest(name = "[{index}] channelType={0}")
	@ValueSource(classes = {DirectChannel.class, PollableSource.class})
	public <T> void testPostProcessorAppliedToErrorQueueMessage(Class<T> channelType,
																JCSMPSession jcsmpSession,
																SpringCloudStreamContext context,
																TestInfo testInfo) throws Exception {
		SolaceTestBinder binder = context.getBinder();
		binder.getBinder().setErrorQueueMessagePostProcessor((received, outgoing, failure) ->
				outgoing.getProperties().putString("customMetadata", channelType.getSimpleName()));

		ConsumerInfrastructureUtil<T> consumerInfrastructureUtil = context.createConsumerInfrastructureUtil(channelType);
		DirectChannel moduleOutputChannel = context.createBindableChannel("output", new BindingProperties());
		T moduleInputChannel = consumerInfrastructureUtil.createChannel("input", new BindingProperties());

		String destination = RandomStringUtils.randomAlphanumeric(10);
		Binding<MessageChannel> producerBinding = binder.bindProducer(destination, moduleOutputChannel,
				context.createProducerProperties(testInfo));

		ExtendedConsumerProperties<SolaceConsumerProperties> consumerProperties = context.createConsumerProperties();
		consumerProperties.setMaxAttempts(1);
		consumerProperties.getExtension().setAutoBindErrorQueue(true);
		Binding<T> consumerBinding = consumerInfrastructureUtil.createBinding(binder, destination,
				RandomStringUtils.randomAlphanumeric(10), moduleInputChannel, consumerProperties);

		context.binderBindUnbindLatency();

		consumerInfrastructureUtil.sendAndSubscribe(moduleInputChannel, 1,
				() -> moduleOutputChannel.send(MessageBuilder.withPayload(UUID.randomUUID().toString().getBytes())
						.build()),
				(msg, callback) -> {
					callback.run();
					throw new RuntimeException("Throwing expected exception!");
				});

		ConsumerFlowProperties errorQueueFlowProperties = new ConsumerFlowProperties();
		errorQueueFlowProperties.setEndpoint(JCSMPFactory.onlyInstance()
				.createQueue(binder.getConsumerErrorQueueName(consumerBinding)));
		errorQueueFlowProperties.setStartState(true);
		FlowReceiver flowReceiver = jcsmpSession.createFlow(null, errorQueueFlowProperties);
		try {
			BytesXMLMessage errorQueueMessage = flowReceiver.receive((int) TimeUnit.SECONDS.toMillis(10));
			assertThat(errorQueueMessage).isNotNull();
			assertThat(errorQueueMessage.getProperties().getString("customMetadata"))
					.isEqualTo(channelType.getSimpleName());
			errorQueueMessage.ackMessage();
		} finally {
			flowReceiver.close();
		}

		producerBinding.unbind();
		consumerBinding.unbind();
	}
}
