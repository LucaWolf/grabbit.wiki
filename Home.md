# Welcome to the grabbit wiki!

## Status
The project has been promoted to "stable" and tagged as milestone version 1.0.0 🎉 . 
From this point onward the usual API backward compatible guarantee and semantic versioning applies.


## How-to's
The bulk of this wiki focuses on detailing the usage of this library by presenting a series of small demo applications. 
The complete source code for a matching section can be found in the `examples` folder or the project.
Here is a list of the examples covered:

- [x] a simple [connection](A-simple-connection-and-its-options) and its options 
- [x] customizing [channel options](Channel-options)
- [x] a basic [publisher](Basic-publisher)
- [x] awaiting delivery confirmation: a [convoluted](Awaiting-publish-delivery) way or the [easier](Awaiting-publish-delivery-native) approach
- [x] a basic [consumer](Basic-consumer)
- [x] [batch consuming](Batch-consuming) with partial aknowledgement.
- [x] [routing](Routing-publisher) and binding keys
- [x] infrastructure maintenance - [topologies](Topology)


## Testing
Unfortunately I am unable to provide full unit or integration tests for such a complex service interaction -- particularly with a view to any 
expected status of connections and channel recovery, messages delivery and replay (following NAK/re-enqueue) order.

If you have any insights on how these tests could be achieved I would love to hear your input 🙏. 
For now the proof in the pudding is by running a RabbitMQ local service together with the examples and
 manually flip on and off the rabbit service (kill it, purge queues and messages, etc.)

```bash
podman run --rm -d -p 5672:5672 -p 15672:15672 --name some-rabbit rabbitmq:management
./examples/consumer/consumer
podman ps
podman stop some-rabbit
```
