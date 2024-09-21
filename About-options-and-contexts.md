
## About options and contexts

### General Options

Both connections and channels use internally an "options" object. For connections this is an `ConnectionOptions` and
for channels it is an `ChannelOptions`. Their base values are started with some decent defaults and then are personalised
with the values passed as `optFunc` in the `NewConnection`, `NewChannel`, `NewConsumer` or `NewPublisher` calls.

There is also some degree of inheritance from connections towards channels. These fields are commonly passed down to all channels:

- the Events notifier channel
- the Delayer used for time gaps between recovery attempts
- the Publish notification callback
- the Returns notifications callback
- the Processer callback for received messages
- the Context

### Operation related options
Additionally the the general configuration options, the publishers and consumers require additional parameters for their 
specific mode of operations. These are passed as `PublisherOptions` and `ConsumerOptions` to the corresponding "New" routines.
Both publisher and consumers will have their `ChanUsageParameters` initialised with such `opt` parameters and then 
convert them into general options via the `WithChannelOptionUsageParams` before creating a supporting `Channel` object. Listing the implementation details for brevity only (users 
should not care about):

```go
func NewConsumer(conn *Connection, opt ConsumerOptions, optFunc ...func(*ChannelOptions)) *Consumer {
    useParams := ChanUsageParameters{
      ConsumerUsageOptions: opt.ConsumerUsageOptions,
    }
    chanOpt := append(optFunc, WithChannelOptionUsageParams(useParams))

    return &Consumer{
      channel: NewChannel(conn, chanOpt...),
      opt:     opt,
    }
}

func NewPublisher(conn *Connection, opt PublisherOptions, optFunc ...func(*ChannelOptions)) *Publisher {
    useParams := ChanUsageParameters{
      PublisherUsageOptions: opt.PublisherUsageOptions,
    }
    chanOpt := append(optFunc, WithChannelOptionUsageParams(useParams))

    return &Publisher{
      channel: NewChannel(conn, chanOpt...),
      opt:     opt,
    }
}
```
Please refer to the documentation of the `PublisherUsageOptions` and `ConsumerUsageOptions` for further details. An 
application is advised to build `opt` parameters on top of the base values provided by `DefaultPublisherOptions` and `DefaultConsumerOptions` by making use of the `With...` helpers.


### Contexts
As mentioned above, contexts are part of inner general options and can be overloaded by the creating routines for connection/channels. 
For channels the value is inherited from the attached connection.

This list describes best operating model of the contexts:

  - Connections will derive a cancellation context out of the set value (initial value defaults to `context.Background()`, 
  overridden by `optFunc`).
  - Channels (standalone, publishers and consumers) will also derive a cancellation context out of the set value, the difference is 
  that the initial default value (i.e. not overridden by `optFunc`) is inherited from the connection.
  - The context cancellation routine is called within the `Close()` function.
  - children contexts (channels) are chained down from the parent (connection) level. This means that cancelling a connection's
  context will automatically cancel all the channels using that connection, subject to the local context being derived from connection's.

A safe model for operating channels is:

  - open a connection with a master context
  - either use the same master context or derive a new one of it, then pass the value to the channels factory
  - close and forget channels as soon as they run out of their intended functional scope
  - prefer manually closing to relying on context cancellation
  - do close the local context when out of functional scope, especially if used for controlling 
    the lifespan of a collection of coroutines (bulk cancellation)
  - remember that context cancellation and closing are idempotent and they call one another 
    (no worries, there is no deep nested recursive calls here)
  - context cancellation DOES propagate downward
  - context cancellation DOES NOT propagate upwards
  - Closing DOES NOT propagate downwards as it only trips over the locally derived context. See `examples/contexts`
    for a proof of concept.




