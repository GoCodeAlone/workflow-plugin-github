package runnerapi

// FreezeManagedJobLeafV2RoutePolicy validates and detaches the complete reviewed
// route policy and returns its existing canonical digest. It does not observe
// GitHub, reserve a job, issue credentials or confer execution authority.
// Callers must supply trusted control-plane configuration and independently
// validate the exact durable intent before any effect.
func FreezeManagedJobLeafV2RoutePolicy(policy ManagedJobLeafV2Policy) (ManagedJobLeafV2Policy, string, error) {
	frozen, digest, ok := freezeManagedJobLeafV2RoutePolicy(policy)
	if !ok {
		return ManagedJobLeafV2Policy{}, "", ErrQueuedDemandUncertain
	}
	return frozen, digest, nil
}
