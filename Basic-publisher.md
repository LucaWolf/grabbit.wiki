## Scope
In this section we will cover how to create a publisher and use it for 
sending messages.

All sources are available under `examples/publisher` folder

## The _main_ function
We would need the usual connection boiler plate.

```go
func main() {
    ConnectionName := "conn.main"
    ChannelName := "chan.publisher.example"
    QueueName := "workload"

    ctxMaster, ctxCancel := context.WithCancel(context.TODO())
    pubStatusChan := make(chan grabbit.Event, 32)

    // await and log any infrastructure notifications
    go func() {
        for event := range pubStatusChan {
          log.Println("publisher.notification: ", event)
          // _ = event
        }
    }()

    conn := grabbit.NewConnection(
        "amqp://guest:guest@localhost", amqp.Config{},
        grabbit.WithConnectionOptionContext(ctxMaster),
        grabbit.WithConnectionOptionName(ConnectionName),
    )
}
```
Before declaring a publisher object is good practice to define a base set of 
publishing options for it.
```go
pubOpt := grabbit.DefaultPublisherOptions()
pubOpt.WithKey(QueueName).WithContext(ctxMaster).WithConfirmationsCount(20)
```
We could also define the desired queues architecture (aka topology) at this point. 
We will talk in detail about them in a separate wiki entry, for now let's use
a simple queue (bound to the default "" exchange by the RabbitMQ engine).
```go
topos := make([]*grabbit.TopologyOptions, 0, 8)
topos = append(topos, &grabbit.TopologyOptions{
    Name:          QueueName,
    IsDestination: true,
    Durable:       true,
    Declare:       true,
})
```

We then declare the actual grabbit.Publisher object we want using for sending data and await for its channel to be established. Then we could go on about advertising some messages.
```go
publisher := grabbit.NewPublisher(conn, pubOpt,
    grabbit.WithChannelOptionContext(ctxMaster),
    grabbit.WithChannelOptionName(ChannelName),
    grabbit.WithChannelOptionTopology(topos),
    grabbit.WithChannelOptionNotification(pubStatusChan),
    grabbit.WithChannelOptionDown(OnPubDown),
    grabbit.WithChannelOptionUp(OnPubUp),
    grabbit.WithChannelOptionRecovering(OnPubReattempting),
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

PublishMsg(publisher, 0, 5)
```

Finally, we wait on the user shutting down the application.
```go
defer func() {
    log.Println("app closing connection and dependencies")

    if err := publisher.Close(); err != nil {
        log.Println("cannot close publisher: ", err)
    }
    // associated chan is gone, can no longer send data
    PublishMsg(publisher, 5, 10) // expect failures

    if err := conn.Close(); err != nil {
        log.Print("cannot close conn: ", err)
    }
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
<-done
```

## Sending data
We are calling the `Publish()` routine which internally uses the publishing options
already passed when we created the `Publisher` object. 
Basically those "publishing options" act as a sort of soft binding between our object
and a desired target queue. Note that this soft binding is independent from the topology queue:

  - publishing options are simply a soft binding, as in where to send data
  - topology is all about creating the infrastructure (declare queues and exchanges) 

If for some reason we wanted to use this publisher to send data to different targets
we could simply use the `PublishWithOptions()` call which would shunt the creation time publishing options 
for the current call only.

```go
func PublishMsg(publisher *grabbit.Publisher, start, end int) {
    // msg holder
    message := amqp.Publishing{}
    data := make([]byte, 0, 64)
    buff := bytes.NewBuffer(data)

    for i := start; i < end; i++ {
        // build message
        <-time.After(1 * time.Second)
        buff.Reset()
        buff.WriteString(fmt.Sprintf("test number %04d", i))
        message.Body = buff.Bytes()
        log.Println("going to send:", buff.String())

        if err := publisher.Publish(message); err != nil {
            log.Println("publishing failed with: ", err)
        }
    }
}
```

## Callbacks
```go
func OnPubDown(name string, err grabbit.OptionalError) bool {
    log.Printf("callback_down: {%s} went down with {%s}", name, err)
    return true // want continuing
}

func OnPubUp(name string) {
   log.Printf("callback_up: {%s} went up", name)
}

func OnPubReattempting(name string, retry int) bool {
    log.Printf("callback_redo: {%s} retry count {%d}", name, retry)
    return true // want continuing
}

// CallbackNotifyPublish
func OnNotifyPublish(confirm amqp.Confirmation, ch *grabbit.Channel) {
    log.Printf("callback: publish confirmed status [%v] from queue [%s]\n", confirm.Ack, ch.Queue())
}

// CallbackNotifyReturn
func OnNotifyReturn(confirm amqp.Return, ch *grabbit.Channel) {
    log.Printf("callback: publish returned from queue [%s]\n", ch.Queue())
}
```

