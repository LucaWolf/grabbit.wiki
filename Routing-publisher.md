## Scope
In this section we will cover how to transfer messages from exchanges to desired
queues via routing keys by using topologies.

All sources are available under `examples/publisher_routing` folder.


## Sending data
In the `publishSomeLogs` we are calling the `PublishWithOptions()` routine .
The `opt` parameter is used for:

  - reusing a personalised instance with a desired { exchange, routing key } tuple
  - embedding the exchange & key name in the message itself (in order 
    to validate the correctness of the delivery mechanism).

```go
func publishSomeLogs(
    publisher *grabbit.Publisher,
    opt grabbit.PublisherOptions,
    start, end int) {

    message := amqp.Publishing{}
    data := make([]byte, 0, 64)
    buff := bytes.NewBuffer(data)

    for i := start; i < end; i++ {
        buff.Reset()
        buff.WriteString(fmt.Sprintf("msg ID %04d for target (%s, %s)",
            i, opt.Exchange, opt.Key))

        message.Body = buff.Bytes()
        if err := publisher.PublishWithOptions(opt, message); err != nil {
            log.Println("publishing failed with: ", err)
        }
    }
}
```


## Receiving data
In order to validate the routing mechanism, we implement a couple of consumers
receiving from our two final destinations: `QUEUE_PAGERS` and `QUEUE_EMAILS`. The
processing routine is the same for both consumers.

```go
func MsgHandler(
    props *grabbit.DeliveriesProperties,
    messages []grabbit.DeliveryData,
    mustAck bool,
    ch *grabbit.Channel) {

    for _, msg := range messages {
        log.Printf("  [%s][%s] got message: %s\n",
            ch.Name(), props.ConsumerTag,
            string(msg.Body))
        ch.Ack(msg.DeliveryTag, false)
    }
}
```


## The _main_ function
We would need the usual connection boiler plate.

```go
func main() {
    connStatusChan := make(chan grabbit.Event, 10)
    defer close(connStatusChan)

    ctxMaster, ctxCancel := context.WithCancel(context.TODO())

    // await and log any infrastructure notifications
    go func() {
        for event := range connStatusChan {
            log.Println("notification: ", event)
        }
    }()

    conn := grabbit.NewConnection(
        "amqp://guest:guest@localhost", amqp.Config{},
        grabbit.WithConnectionOptionContext(ctxMaster),
        grabbit.WithConnectionOptionName("conn.main"),
        grabbit.WithConnectionOptionNotification(connStatusChan),
    )
```

Then we need defining a publisher and the desired topologies.

Since the current design does not allow using a list of `Bind`s for the same declaration, 
we resort to declaring the same queue multiple times but with different binding rules. 
This is perfectly fine as the `amqp` declare queue/exchange are idempotent 
operations (when using consistent parameters).

We start by declaring the base exchanges:
```go
    const EXCHANGE_LOGS = "exch.direct.logs" // direct key dispatch exchange
    const EXCHANGE_GATEWAY = "exch.topic"    // by topic dispatch exchange

    topos := make([]*grabbit.TopologyOptions, 0, 8)
    // create an ephemeral 'logs' exchange
    topos = append(topos, &grabbit.TopologyOptions{
        Name:          EXCHANGE_LOGS,
        Declare:       true,
        IsExchange:    true,
        IsDestination: false,
        Durable:       false,
        Kind:          "direct",
    })
    topos = append(topos, &grabbit.TopologyOptions{
        Name:          EXCHANGE_GATEWAY,
        Declare:       true,
        IsExchange:    true,
        IsDestination: false,
        Durable:       false,
        Kind:          "topic",
    })
```

then we declare the target queues and their bindings for messages flowing as:

| Exchange          | via | Key             |into | Destination queue | Note     |
| --------------    | --- | ----------------|---  | -------------     | ------   |
| EXCHANGE_LOG      | ->  | KEY_ALERTS      | ->  | QUEUE_PAGERS      |          |
| EXCHANGE_GATEWAY  | ->  | KEY_TOPIC_ALERTS| ->  | QUEUE_PAGERS      |          |
| "" (default)      | ->  | QUEUE_PAGERS    | ->  | QUEUE_PAGERS      | implicit |
| EXCHANGE_LOGS     | ->  | KEY_INFO        | ->  | QUEUE_EMAILS      |          |
| EXCHANGE_GATEWAY  | ->  | KEY_TOPIC_INFO  | ->  | QUEUE_EMAILS      |          |
| "" (default)      | ->  | QUEUE_EMAILS    | ->  | QUEUE_EMAILS      | implicit |

```go
    const KEY_ALERTS = "key.alert"           // routing key into pagers queue
    const KEY_INFO = "key.info"              // routing key into emails queue
    const KEY_TOPIC_ALERTS = "*.alerts"      // alerts key mask for topic exchange
    const KEY_TOPIC_INFO = "*.info"          // key mask for topic  exchange
    const QUEUE_PAGERS = "queue.pagers"      // alerts deposit for alert routed messages
    const QUEUE_EMAILS = "queue.emails"      // emails deposit for info routed messages
    
    // create an ephemeral 'pagers' queue, 
    // bound to 'logs' exchange and route key 'alert'
    topos = append(topos, &grabbit.TopologyOptions{
        Name:    QUEUE_PAGERS,
        Declare: true,
        Bind: grabbit.TopologyBind{
            Enabled: true,
            Peer:    EXCHANGE_LOGS,
            Key:     KEY_ALERTS,
        },
    })
    // same queue but bound to a topic exchange.
    topos = append(topos, &grabbit.TopologyOptions{
        Name:    QUEUE_PAGERS,
        Declare: true, // a must for applying a bind
        Bind: grabbit.TopologyBind{
            Enabled: true,
            Peer:    EXCHANGE_GATEWAY,
            Key:     KEY_TOPIC_ALERTS,
        },
    })
    // create an ephemeral 'email' queue, 
    // bound to 'logs' exchange and route key 'info'
    topos = append(topos, &grabbit.TopologyOptions{
        Name:    QUEUE_EMAILS,
        Declare: true,
        Bind: grabbit.TopologyBind{
            Enabled: true,
            Peer:    EXCHANGE_LOGS,
            Key:     KEY_INFO,
        },
    })
    // same queue but bound to a topic exchange.
    topos = append(topos, &grabbit.TopologyOptions{
        Name:    QUEUE_EMAILS,
        Declare: true, // a must for applying a bind
        Bind: grabbit.TopologyBind{
            Enabled: true,
            Peer:    EXCHANGE_GATEWAY,
            Key:     KEY_TOPIC_INFO,
        },
    })
``` 

then we define a publishers and send desired payloads:
```go
    opt := grabbit.DefaultPublisherOptions()
    opt.WithContext(ctxMaster).WithConfirmationsCount(20)

    publisher := grabbit.NewPublisher(conn, opt,
        grabbit.WithChannelOptionName("chan.publisher"),
        grabbit.WithChannelOptionTopology(topos),
    )

    if !publisher.AwaitAvailable(10*time.Second, 1*time.Second) {
        log.Println("publisher not ready yet")
        ctxCancel()
        <-time.After(3 * time.Second)
        log.Println("EXIT")
        return
    }

    // via direct exchange: these should end up on the QueueAlerts
    opt.WithExchange(EXCHANGE_LOGS).WithKey(KEY_ALERTS)
    publishSomeLogs(publisher, opt, 0, 5)
    // via topic exchanage: these should also end up on the QueueAlerts
    opt.WithExchange(EXCHANGE_GATEWAY).WithKey("gw.alerts")
    publishSomeLogs(publisher, opt, 5, 10)
    // via default gateway: straight onto the queue
    opt.WithExchange("").WithKey(QUEUE_PAGERS)
    publishSomeLogs(publisher, opt, 10, 15)

    // these should end up on the QueueInfo
    opt.WithExchange(EXCHANGE_LOGS).WithKey(KEY_INFO)
    publishSomeLogs(publisher, opt, 15, 20)
    // these should also end up on the QueueInfo
    opt.WithExchange(EXCHANGE_GATEWAY).WithKey("gw.info")
    publishSomeLogs(publisher, opt, 20, 25)
    // via default gateway: straight onto the queue
    opt.WithExchange("").WithKey(QUEUE_EMAILS)
    publishSomeLogs(publisher, opt, 25, 30)
```

We also need the consumers to trace the routing flow:
```go
    optConsumer := grabbit.DefaultConsumerOptions()
    optConsumer.WithPrefetchTimeout(7 * time.Second)

    _ = grabbit.NewConsumer(conn,
        *optConsumer.WithName("cons.emails").WithQueue(QUEUE_EMAILS),
        grabbit.WithChannelOptionName("chan.emails/info"),
        grabbit.WithChannelOptionProcessor(MsgHandler),
    )
    _ = grabbit.NewConsumer(conn,
        *optConsumer.WithName("cons.pagers").WithQueue(QUEUE_PAGERS),
        grabbit.WithChannelOptionName("chan.pagers/alert"),
        grabbit.WithChannelOptionProcessor(MsgHandler),
    )
```

Finally, we wait on the user shutting down the application.
```go
    // block main thread - wait for shutdown signal
    log.Println("awaiting signal")
    sigs := make(chan os.Signal, 1)
    signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
    <-sigs

    ctxCancel()
    <-time.After(3 * time.Second)
    log.Println("EXIT")
```
