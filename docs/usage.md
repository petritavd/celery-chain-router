# Using Celery Chain Router

## Basic Usage

The most basic setup involves creating a ChainRouter instance and configuring it with your Celery app:

    from celery import Celery
    from celery_chain_router import ChainRouter

    # Create your Celery app
    app = Celery('myapp')
    app.conf.update(
        broker_url='redis://localhost:6379/0',
        result_backend='redis://localhost:6379/0',
    )

    # Create the router
    router = ChainRouter()

    # Register workers
    router.register_worker("worker1")
    router.register_worker("worker2")

    # Configure Celery to use the router
    app.conf.task_routes = router

## Advanced Configuration

### Custom Universe Size

The `universe_size` parameter determines the size of the permutation space used for task routing. A larger universe can provide more precise routing but may require more memory:

    router = ChainRouter(universe_size=50000)

### Deterministic Routing with Seeds

You can provide a specific random seed to ensure the permutation (and thus the routing) is deterministic across restarts:

    router = ChainRouter(seed=12345)

### Persistent Worker Positions

Worker positions are saved to a file by default. You can specify a custom file path:

    router = ChainRouter(persistent_file="/path/to/workers.json")

To reset the persistent state:

    router = ChainRouter(reset_persistent=True)

## Task Distribution Patterns

### Data Locality

The router is designed to maintain data locality by routing related tasks to the same worker. This is useful for tasks that operate on the same data:

    # These tasks will likely be routed to the same worker
    result1 = process_data.delay(dataset_id=42)
    result2 = analyze_data.delay(dataset_id=42)

### Load Balancing

The router automatically balances load across workers while maintaining data locality when possible.

## Monitoring

You can get statistics about task distribution:

    # Check how tasks have been distributed
    stats = router.get_stats()
    print(stats)  # {'worker1': 120, 'worker2': 113, ...}

## Best Practices

1. Register all worker queues before sending tasks
2. Use meaningful task arguments that affect routing
3. For maximum data locality benefits, ensure related tasks have similar argument values
4. Start workers with names that match the registered queues 