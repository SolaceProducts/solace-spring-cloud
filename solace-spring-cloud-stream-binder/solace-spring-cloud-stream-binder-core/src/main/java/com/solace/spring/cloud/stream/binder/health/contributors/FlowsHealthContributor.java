package com.solace.spring.cloud.stream.binder.health.contributors;

import com.solace.spring.cloud.stream.binder.health.indicators.FlowHealthIndicator;
import org.springframework.boot.health.contributor.CompositeHealthContributor;
import org.springframework.boot.health.contributor.HealthContributors;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

public final class FlowsHealthContributor implements CompositeHealthContributor {
	private final Map<String, FlowHealthIndicator> flowHealthContributor = new ConcurrentHashMap<>();

	public void addFlowContributor(String flowId, FlowHealthIndicator flowHealthIndicator) {
		flowHealthContributor.put(flowId, flowHealthIndicator);
	}

	public void removeFlowContributor(String flowId) {
		flowHealthContributor.remove(flowId);
	}

	@Override
	public FlowHealthIndicator getContributor(String flowId) {
		return flowHealthContributor.get(flowId);
	}

	@Override
	public Stream<HealthContributors.Entry> stream() {
		return flowHealthContributor.entrySet()
				.stream()
				.map((entry) -> new HealthContributors.Entry(entry.getKey(), entry.getValue()));
	}
}
