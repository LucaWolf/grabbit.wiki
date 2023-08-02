# Topologies

These are the structures controlling the queues and exchanges definition and
the relation between them (routing). The usual approaches for declaring the 
infrastructure from the application side are:

  - ❌ define nothing. This works only for already defined and persistent queues.
  - ⚠️ define once (e.g. via init) and use later. This only works for 
   persistent queues as any server restart will forgo your ephemeral data.
  - ✔️ always attempt their declaration on connection/channel establishment 
   (includes when recovering) via the `TopologyOptions` array parameter of 
   `WithChannelOptionTopology`. Most of the time this should be the preferred way
   as queue re-declaration is idempotent and there are no heavy penalties.

## TopologyOptions (struct)

This section will try shedding some light on a few fields that are not very explicitly
covered in the manual. The default values follow the language specifications 
(e.g. missing bool fields are 'false').

  - `IsExchange` should be set for exchanges only.
  - `Bind` defines the link between the current object (be it queue or exchange) and
   an exchange. The binding direction will be covered in the `TopologyBind` section.
  - `Kind` is only applicable to exchanges
  - the usual controlling flags like durable, auto-delete, exclusive, internal, noWait, etc 
   are passes directly to the base `amqp` library.
  - `Declare` will enable creating the queue/exchange listed in this current object.
   Do note that persistent infrastructure is not recreated during connection/channels
   recovery as we trust the RabbitMQ engine to handle this case.
  - will talk about `IsDestination` in the next paragraph.

IsDestination plays these roles:

- sets the channel queue name (last topology in the list wins) for
   * listing name via `Queue()` from within the notifications
   * overrides the `ConsumerQueue` (of ChanUsageParameters). This means
    that if a consumer uses topologies with IsDestination set at creation time
    then it reads data from that queue `Name` (last entry wins) instead of the value provided 
    via `WithQueue()` option. More explicit, setting up a consumer defines all 
    topologies then does:
      ```go
      qName := ch.opt.implParams.ConsumerQueue // from WithQueue()
      // from last topology with IsDestination
      if len(ch.queue) != 0 {
          qName = ch.queue
      }
      consumer, err := ch.baseChan.super.Consume(qName,..)
      ```
- sets the binding direction between two exchanges. When `IsDestination` is set
the messages are routed from `Bind.Peer` (source) to `Name` (destination),
 otherwise the reversed flow is set. See `GetRouting()`.

## TopologyBind (struct)
This allows binding queues or exchanges to another exchange. The `Enabled` flag
 must always be on. `Peer` indicates the source (always for bound queues,
 if IsDestination set for exchanges) or the destination (IsDestination reset for exchanges).

 ## Examples

A simple persistent queue:
```go
&grabbit.TopologyOptions{
    Name:          "notifications",
    IsDestination: true,
    Durable:       true,
    Declare:       true,
})
```

A direct exchange:
```go
&grabbit.TopologyOptions{
    Name:          "logs",
    Declare:       true,
    IsExchange:    true,
    IsDestination: false,
    Durable:       false,
    Kind:          "direct",
}
```

A fan-out exchange:
```go
&grabbit.TopologyOptions{
    Name:          "alerts",
    Declare:       true,
    IsExchange:    true,
    IsDestination: false,
    Durable:       false,
    Kind:          "fanout",
}
```
 
A 'syslogs' queue bound to custom 'logs' exchange for 'system' routing key
```go
&grabbit.TopologyOptions{
    Name:    "syslogs",
    Declare: true,
    Bind: grabbit.TopologyBind{
        Enabled: true,
        Peer:    "logs", 
        Key:     "system",
    },
}
```

An 'applogs' queue bound to custom 'logs' exchange for 'application' routing key
```go
&grabbit.TopologyOptions{
    Name:    "applogs",
    Declare: true,
    Bind: grabbit.TopologyBind{
        Enabled: true,
        Peer:    "logs", 
        Key:     "application",
    },
}
```

A 'dispatcher' exchange spilling into 'logs' exchange when routing key 'system'
```go
&grabbit.TopologyOptions{
    Name:          "dispatcher",
    Declare:       true,
    IsExchange:    true,
    IsDestination: false, // source for binding
    Durable:       false,
    Kind:          "direct",
    Bind: grabbit.TopologyBind{
        Enabled: true,
        Peer:    "logs", 
        Key:     "system",
    },
}
```

Same 'dispatcher' exchange spilling into previous 'logs' exchange
, this time when the routing key is 'application'
```go
&grabbit.TopologyOptions{
    Name:          "dispatcher",
    Declare:       true,
    IsExchange:    true,
    IsDestination: false, // source for binding
    Durable:       false,
    Kind:          "direct",
    Bind: grabbit.TopologyBind{
        Enabled: true,
        Peer:    "logs", 
        Key:     "application",
    },
}
```
