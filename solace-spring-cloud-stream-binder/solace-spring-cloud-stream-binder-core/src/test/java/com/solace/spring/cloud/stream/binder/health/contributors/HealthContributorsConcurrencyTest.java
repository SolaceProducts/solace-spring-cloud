package com.solace.spring.cloud.stream.binder.health.contributors;

import com.solace.spring.cloud.stream.binder.health.indicators.FlowHealthIndicator;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

public class HealthContributorsConcurrencyTest {
	@Test
	public void testFlowsHealthContributorStreamWithConcurrentAdd() {
		FlowsHealthContributor contributor = new FlowsHealthContributor();
		contributor.addFlowContributor("flow-1", new FlowHealthIndicator());
		contributor.addFlowContributor("flow-2", new FlowHealthIndicator());

		AtomicBoolean added = new AtomicBoolean();
		assertThatCode(() -> contributor.stream().forEach(entry -> {
			if (added.compareAndSet(false, true)) {
				contributor.addFlowContributor("flow-3", new FlowHealthIndicator());
			}
		})).doesNotThrowAnyException();
		assertThat(contributor.getContributor("flow-3")).isNotNull();
	}

	@Test
	public void testFlowsHealthContributorStreamWithConcurrentRemove() {
		FlowsHealthContributor contributor = new FlowsHealthContributor();
		contributor.addFlowContributor("flow-1", new FlowHealthIndicator());
		contributor.addFlowContributor("flow-2", new FlowHealthIndicator());

		AtomicBoolean removed = new AtomicBoolean();
		assertThatCode(() -> contributor.stream().forEach(entry -> {
			if (removed.compareAndSet(false, true)) {
				contributor.removeFlowContributor("flow-2");
			}
		})).doesNotThrowAnyException();
	}

	@Test
	public void testBindingsHealthContributorStreamWithConcurrentAdd() {
		BindingsHealthContributor contributor = new BindingsHealthContributor();
		contributor.addBindingContributor("binding-1", new BindingHealthContributor(new FlowsHealthContributor()));
		contributor.addBindingContributor("binding-2", new BindingHealthContributor(new FlowsHealthContributor()));

		AtomicBoolean added = new AtomicBoolean();
		assertThatCode(() -> contributor.stream().forEach(entry -> {
			if (added.compareAndSet(false, true)) {
				contributor.addBindingContributor("binding-3",
						new BindingHealthContributor(new FlowsHealthContributor()));
			}
		})).doesNotThrowAnyException();
		assertThat(contributor.getContributor("binding-3")).isNotNull();
	}

	@Test
	public void testBindingsHealthContributorStreamWithConcurrentRemove() {
		BindingsHealthContributor contributor = new BindingsHealthContributor();
		contributor.addBindingContributor("binding-1", new BindingHealthContributor(new FlowsHealthContributor()));
		contributor.addBindingContributor("binding-2", new BindingHealthContributor(new FlowsHealthContributor()));

		AtomicBoolean removed = new AtomicBoolean();
		assertThatCode(() -> contributor.stream().forEach(entry -> {
			if (removed.compareAndSet(false, true)) {
				contributor.removeBindingContributor("binding-2");
			}
		})).doesNotThrowAnyException();
	}
}
