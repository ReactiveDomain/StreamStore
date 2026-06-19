namespace PowerModels.Persistence;

// LongRunning shared-host tests share one database; run serially to avoid cross-test interference.
[CollectionDefinition("SharedSubscription", DisableParallelization = true)]
public sealed class SharedSubscriptionCollection;
