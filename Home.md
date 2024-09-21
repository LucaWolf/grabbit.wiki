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
A first step in unit tests to RabbitMQ container integration has been completed. The service used for all tests
is now started via the setup routine in the main entry point `TestMain`. Please refer to the `container_setup_test.go` file 
for implementation details. Currently is using `podman` as the `CONTAINER_ENGINE` but switching to regular docker should be
no hassle. 

Then simply run:
```bash
go test -race -coverprofile coverage/cover.out
go tool cover -html=coverage/cover.out
```
