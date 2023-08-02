## Scope
In this section we will cover how to configure a channel. Please note that
we call directly the `NewChannel()` to obtain a `Channel` handler but this 
is just for demonstrating the API. In real implementations you would 
be better off with creating a `NewConsumer()` or `NewPublisher()`. None the less,
you could still use NewChannel() when doing simple isolated interactions with 
the RabbitMQ service (like e.g. `QueueDeclarePassive` or `QueueDeclare`, etc.)

All sources are available under `examples/channel` folder

## The _main_ function
We would need the usual connection boiler plate.

```go
func main() {
    connStatusChan := make(chan grabbit.Event, 32)
    // capture status notifications and perform desired actions 
    // based on this like e.g. cancel the global context, adjust metrics, 
    // exit the app... whatever your requirements fancy
    go func() {
        for event := range connStatusChan {
          // isolate the noise, we want to see only the 'cmd' notifications
          // log.Print("conn.notification: ", event)
          // process any event by .SourceType, .SourceName and .Kind
          _ = event
        }
    }()

    conn := grabbit.NewConnection(
        "amqp://guest:guest@localhost", amqp.Config{},
        grabbit.WithConnectionOptionName(ConnectionName),
        grabbit.WithConnectionOptionNotification(connStatusChan),
        grabbit.WithConnectionOptionDown(ConnDown),
        grabbit.WithConnectionOptionUp(ConnUp),
        grabbit.WithConnectionOptionRecovering(ConnReattempting),
    )
}
```

Then we declare the actual grabbit.Channel object we want using for sending/receiving data or commands.
Optionally, this time we reserve a separate status channel than for the connection. 
We also introduce the cancellation context option in case we want our data channel to be reactive 
to the calling environment.

```go
dataStatusChan := make(chan grabbit.Event, 5)
ctxData, ctxDataCancel := context.WithCancel(context.TODO())

dataCh := grabbit.NewChannel(conn,
    grabbit.WithChannelOptionContext(ctxData),
    grabbit.WithChannelOptionName("chan.data"),
    grabbit.WithChannelOptionNotification(dataStatusChan),
    grabbit.WithChannelOptionDown(DataChanDown),
    grabbit.WithChannelOptionUp(DataChanUp),
    grabbit.WithChannelOptionRecovering(DataChanReattempting),
    // we also support these:
    // WithChannelOptionDelay(...)      // see DelayProvider
    // WithChannelOptionNotifyPublish() // see CallbackNotifyPublish, publishers
    // WithChannelOptionNotifyReturn()  // see CallbackNotifyReturn, publishers
    // WithChannelOptionProcessor()     // see CallbackProcessMessages, consumers
    // WithChannelOptionTopology()      // see TopologyOptions, publishers/consumers
    // WithChannelOptionUsageParams()   // see ChanUsageParameters, publishers/consumers
)
```

By design, the callbacks (apart of the `WithChannelOptionProcessor`) and event notifications 
are not passed a reference to the originating channel. If that is required in your applications,
you may get around this issue by using the closure style parameters. Having said that, the recommended usage style
is to create consumers and publishers and await their channels to be ready (see `(*Consumer) Available()`).

```go
// data channel related notifications and perform desired actions based on this
go func(ch *grabbit.Channel) {
    for event := range dataStatusChan {
        log.Print("cmd.notification: ", event)

        if event.Kind == grabbit.EventUp {
            // this throws on error, play safe.
            // q, err := dataCh.QueueDeclarePassive("grabbit_demo_data", ...)
            if q, err := dataCh.QueueDeclare(
                  "grabbit_demo_data",
                  false, true, false, false,
                  make(amqp.Table)); err != nil {
              
                // depending on the amqp implementation details
                // your channel could have gone missing
                log.Print("cmd error: ", err)
            } else {
                log.Printf("queue [%s] has [%d] pending messages", q.Name, q.Messages)
            }
        }
    }
}(dataCh)
```

Finally, we wait on the user shutting down the application, where we demonstrate the use of context cancellation

```go
defer func() {
    fmt.Println("app closing connection and dependencies")
    // Note: both close and context cancellation are safe to call multiple times
    // Warning: no EventDown / EventClosed pushed by ctx cancellation!
    _ = dataCh.Close() // either/or via app intention		
    ctxDataCancel()    // either/or via external context.
    
    <-time.After(3 * time.Second)
    if err := conn.Close(); err != nil {
        log.Print("cannot close conn: ", err)
    }
    <-time.After(3 * time.Second)
}()

// block main thread - wait for shutdown signal
sigs := make(chan os.Signal, 1)
done := make(chan struct{})

signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

go func() {
    sig := <-sigs
    fmt.Println()
    fmt.Println(sig)
    close(done)
}()

fmt.Println("awaiting signal")
<-done
```

## Callbacks
```go
func ConnDown(name string, err grabbit.OptionalError) bool {
    // log.Printf("callback_down: {%s} went down with {%s}", name, err)
    return true // want continuing
}

func ConnUp(name string) {
    // log.Printf("callback_up: {%s} went up", name)
}

func ConnReattempting(name string, retry int) bool {
    // log.Printf("callback_redo: {%s} retry count {%d}", name, retry)
    return true // want continuing
}

func DataChanDown(name string, err grabbit.OptionalError) bool {
    log.Printf("callback_down: {%s} went down with {%s}", name, err)
    return true // want continuing
}

func DataChanUp(name string) {
    log.Printf("callback_up: {%s} went up", name)
}

func DataChanReattempting(name string, retry int) bool {
    log.Printf("callback_redo: {%s} retry count {%d}", name, retry)
    return true // want continuing
}
```

