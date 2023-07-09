# Welcome to the grabbit wiki!

## Status
The project has been promoted to "stable" and tagged as milestone version 1.0.0 🎉 . 
From this point onward the usual API backward compatible guarantee and semantic versioning applies.


## How-to's
The rest of this wiki focus will be on detailing the usage of this library via a series of small focused rambles. 
The `examples` folder will contain the complete source code of a matching section. 
Here is a list of the examples I intend to cover:

- [x] a simple connection and its options (see [implementation](https://github.com/LucaWolf/grabbit/wiki/A-simple-connection-and-its-options))
- [x] customizing channel options (see [implementation](https://github.com/LucaWolf/grabbit/wiki/Channel-options))
- [x] a basic publisher (see [implementation](https://github.com/LucaWolf/grabbit/wiki/Basic-publisher))
- [ ] awaiting delivery confirmation (publishing)
- [x] a basic consumer (see [implementation](https://github.com/LucaWolf/grabbit/wiki/Basic-consumer))
- [ ] batch consuming (delivery handling)
- [ ] topologies and routing (binding keys)
- [ ] direct, fanout and topic Exchanges


## Testing
Unfortunately I am unable to provide full unit or integration tests for such a complex service interaction -- particularly with a view to any 
expected status of connections and channel recovery, messages delivery and replay (following NAK/re-enqueue) order.

If you have any insights on how these tests could be achieved I would love to hear your input 🙏. 
For now the proof in the pudding is by running a RabbitMQ local service together with the examples and
 manually flip on and off the rabbit service (kill it, purge queues and messages, etc.)

```bash
podman run --rm -d -p 5672:5672 -p 15672:15672 --name some-rabbit rabbitmq:management
podman ps
podman stop a39e # or some other interaction via the management UI at localhost, port 15672, guest:guest 
```
