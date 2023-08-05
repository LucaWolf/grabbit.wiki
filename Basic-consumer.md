## Scope
In this section we will cover how to create a consumer and use it for 
processing incoming messages.

All sources are available under `examples/consumer` folder

## The _main_ function
We would need the usual connection boiler plate that publishes some messages.
```go
func main() {
    ConnectionName := "conn.main"
    PublisherName := "chan.publisher.example"
    ConsumerOneName := "consumer.one"
    ConsumerTwoName := "consumer.two"
    QueueName := "workload"

    events := make(chan grabbit.Event, 10)
    defer close(events)

    ctxMaster, ctxCancel := context.WithCancel(context.TODO())

    // await and log any infrastructure notifications
    go func() {
      for event := range events {
        log.Println("notification: ", event)
        // _ = event
      }
    }()

    conn := grabbit.NewConnection(
        "amqp://guest:guest@localhost", amqp.Config{},
        grabbit.WithConnectionOptionContext(ctxMaster),
        grabbit.WithConnectionOptionName(ConnectionName),
        grabbit.WithConnectionOptionNotification(events),
    )

    opt := grabbit.DefaultPublisherOptions()
    opt.WithKey(QueueName).WithContext(ctxMaster).WithConfirmationsCount(20)

    topos := make([]*grabbit.TopologyOptions, 0, 8)
    topos = append(topos, &grabbit.TopologyOptions{
        Name:          QueueName,
        IsDestination: true, // this also sets the consumer queue link
        Durable:       true,
        Declare:       true,
    })

    publisher := grabbit.NewPublisher(conn, opt,
        grabbit.WithChannelOptionName(PublisherName),
        grabbit.WithChannelOptionTopology(topos),
        grabbit.WithChannelOptionNotifyPublish(OnNotifyPublish),
        grabbit.WithChannelOptionNotifyReturn(OnNotifyReturn),
    )

    if !publisher.AwaitAvailable(30*time.Second, 1*time.Second) {
        log.Println("publisher not ready yet")
        ctxCancel()
        <-time.After(7 * time.Second)
        log.Println("EXIT")
        return
    }
    PublishMsg(publisher, 0, 35)
```
Just to showcase the parallel consuming capabilities, we kick-off two 
consumers (here each consumer has own coroutine but they could be separate applications). 
Notice how we could re-create (via `WithChannelOptionTopology` parameter) the topologies several times 
(no error as long as they are consistent; this is implicit in same code base sharing some `topos` variable 
but must be watched for when coming from different applications).
The magic bit here is the `WithChannelOptionProcessor` which defines the function used for processing the actual received messages.

```go
rnd := rand.New(rand.NewSource(773274))
mu := sync.Mutex{}

optConsumerOne := grabbit.DefaultConsumerOptions()
optConsumerOne.WithName(ConsumerOneName).
    WithPrefetchCount(1).
    WithQueue("auto_generated_will_take_over"). // IsDestination above
    WithPrefetchTimeout(7 * time.Second)

// start this consumer
grabbit.NewConsumer(conn, optConsumerOne,
    grabbit.WithChannelOptionName("chan."+ConsumerOneName),
    grabbit.WithChannelOptionTopology(topos),
    grabbit.WithChannelOptionDown(OnConsumerDown),
    grabbit.WithChannelOptionUp(OnConsumerUp),
    grabbit.WithChannelOptionRecovering(OnConsumerReattempting),
    grabbit.WithChannelOptionProcessor(MsgHandler(rnd, &mu)),
)

optConsumerTwo := grabbit.DefaultConsumerOptions()
optConsumerTwo.WithName(ConsumerTwoName).
    WithPrefetchCount(1).
    WithQueue("auto_generated_will_take_over"). // IsDestination above
    WithPrefetchTimeout(7 * time.Second)

// start this consumer
grabbit.NewConsumer(conn, optConsumerTwo,
    grabbit.WithChannelOptionName("chan."+ConsumerTwoName),
    grabbit.WithChannelOptionTopology(topos),
    grabbit.WithChannelOptionDown(OnConsumerDown),
    grabbit.WithChannelOptionUp(OnConsumerUp),
    grabbit.WithChannelOptionRecovering(OnConsumerReattempting),
    grabbit.WithChannelOptionProcessor(MsgHandler(rnd, &mu)),
)
```
Another important point here is that the consumer auto-binds to the last `IsDestination` queue in the topology stack. 
Based on this example, you won't find any `auto_generated_will_take_over` in the demo traces. This may inconvenient when sharing topologies 
because `IsDestination` requirements may differ between publishers and consumers!
If no such auto bindings were met then you must define the `WithQueue` option. 
Finally, we wait on the user shutting down the application.
```go
defer func() {
    ctxCancel()
    <-time.After(3 * time.Second)
    log.Println("EXIT")
}()

// block main thread - wait for shutdown signal
sigs := make(chan os.Signal, 1)
done := make(chan struct{})

signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

go func() {
    sig := <-sigs
    log.Println(sig)
    close(done)
}()

log.Println("awaiting signal")
// if we restart the Rabbit engine we should get
// all the topology recreated when conn/channels recovery has completed
<-done
```

## Publishing data
This section is identical to the basic publisher example; no extra functionality was 
needed for implementing this demo.

## Consuming data
In this example we showcase passing a slightly more complex implementation of a message handler
passed as parameter via `WithChannelOptionProcessor`. Basically we are using a closure for providing additional
parameters, in this case the `rnd` and `mu` mutex (or any wrapping user structure for the matter).
Within the implementation, we demo how a real life data processer may decide to reject some messages and possibly 
put them back on the queue (via the `requeue` flag).

The `mustAck` flag indicates if the user implementation is required to handle messages acknowledgement, 
in other words is the opposite of the `WithAutoAck` consumer option.

```go
func MsgHandler(rnd *rand.Rand, mu *sync.Mutex) grabbit.CallbackProcessMessages {
    return func(
            props *grabbit.DeliveriesProperties,
            messages []grabbit.DeliveryData,
            mustAck bool,
            ch *grabbit.Channel) {

        for _, msg := range messages {
            // only global function is goroutine safe, not rand.Rand objects
            mu.Lock()
            r := rnd.Int()
            mu.Unlock()

            action := "ACK"
            if r%2 == 0 {
                action = "NAK - expect this again later on"
            }

            log.Printf("  [%s][%s] got message: %s -- [%s]\n",
                ch.Name(), props.ConsumerTag, string(msg.Body), action)

            if mustAck && len(messages) != 0 {
                // for fun, put back on the queue for other consumers to reap the benefits
                if r%2 == 0 {
                    ch.Nack(msg.DeliveryTag, false, true)
                } else {
                    ch.Ack(msg.DeliveryTag, false)
                }
            }
        }
    }
}
```

## Callbacks
These are similar to the, by now, well known connection and publishers implementations
```go
// CallbackWhenDown
func OnConsumerDown(name string, err grabbit.OptionalError) bool {
    log.Printf("callback: {%s} went down with {%s}", name, err)
    return true // want continuing
}

// CallbackWhenUp
func OnConsumerUp(name string) {
    log.Printf("callback: {%s} went up", name)
}

// CallbackWhenRecovering
func OnConsumerReattempting(name string, retry int) bool {
    log.Printf("callback: connection establish {%s} retry count {%d}", name, retry)
    return true // want continuing
}

// CallbackNotifyPublish
func OnNotifyPublish(confirm amqp.Confirmation, ch *grabbit.Channel) {
    log.Printf("callback: publish confirmed [%v] from  [%s][%s]\n", confirm, ch.Name(), ch.Queue())ch.Queue())
}

// CallbackNotifyReturn
func OnNotifyReturn(confirm amqp.Return, ch *grabbit.Channel) {
    log.Printf("callback: publish returned from [%s][%s]\n", ch.Name(), ch.Queue())
}
``` 
