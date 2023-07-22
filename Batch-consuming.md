## Scope
In this section we will cover how to create consumers that are able to process
more messages at once. This example also shows the possibility to partially process 
deliveries from such batches and re-enqueue the remain. 

All sources are available under `examples/consumer_batch` folder

## The _main_ function
We would need the usual connection boiler plate that publishes some messages, 
`MSG_COUNT` in total in this case.
```go
func main() {
    ConnectionName := "conn.main"
    PublisherName := "chan.publisher.example"
    QueueName := "workload"
    const MSG_COUNT = 500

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
        IsDestination: true,
        Durable:       true,
        Declare:       true,
    })

    publisher := grabbit.NewPublisher(conn, opt,
        grabbit.WithChannelOptionName(PublisherName),
        grabbit.WithChannelOptionTopology(topos),
        grabbit.WithChannelOptionNotifyReturn(OnNotifyReturn),
    )

    if !publisher.AwaitAvailable(30*time.Second, 1*time.Second) {
        log.Println("publisher not ready yet")
        ctxCancel()
        <-time.After(7 * time.Second)
        log.Println("EXIT")
        return
    }
    PublishMsg(publisher, 0, MSG_COUNT)
```
Because we are going to split batches into acknowledged and re-enqueue sets,
with the end scope of having all posted messages eventually processed, 
it would be nice to have some mechanism for confirming the total number of 
the processed items. For this reason, we are going to introduce an artificial
`validate` helper channel as link between the `MsgHandler` processors and
the `HandleMsgRegistry` validating routine.
```go
    rnd := rand.New(rand.NewSource(543752))
    mu := sync.Mutex{}
    validate := make(chan grabbit.DeliveryPayload, 300)

    msgRegistry := make(map[string]struct{})
    muReg := sync.Mutex{}
    go HandleMsgRegistry(ctxMaster, msgRegistry, &muReg, validate)
```

As we have already published a fair bit of messages, we only need to kick off
a bunch of consumers. In order to activate the "bulk" capability we must set
a higher `WithPrefetchCount` option. We've used different values (8, 3, 4 and 7)
for our consumers in order to trigger full set and partial set processing.
The chosen differentiating threshold (within `MsgHandler`) is 5.
```go
    optConsumer := grabbit.DefaultConsumerOptions()
    optConsumer.WithQueue(QueueName).WithPrefetchTimeout(5 * time.Second)

    // start many consumers
    _ = grabbit.NewConsumer(conn,
        *optConsumer.WithPrefetchCount(8).WithName("consumer.one"),
        grabbit.WithChannelOptionName("chan.cons.one"),
        grabbit.WithChannelOptionProcessor(MsgHandler(rnd, &mu, validate)),
    )
    _ = grabbit.NewConsumer(conn,
        *optConsumer.WithPrefetchCount(3).WithName("consumer.two"),
        grabbit.WithChannelOptionName("chan.cons.two"),
        grabbit.WithChannelOptionProcessor(MsgHandler(rnd, &mu, validate)),
    )
    _ = grabbit.NewConsumer(conn,
        *optConsumer.WithPrefetchCount(4).WithName("consumer.three"),
        grabbit.WithChannelOptionName("chan.cons.three"),
        grabbit.WithChannelOptionProcessor(MsgHandler(rnd, &mu, validate)),
    )
    _ = grabbit.NewConsumer(conn,
        *optConsumer.WithPrefetchCount(7).WithName("consumer.four"),
        grabbit.WithChannelOptionName("chan.cons.four"),
        grabbit.WithChannelOptionProcessor(MsgHandler(rnd, &mu, validate)),
    )
```

Finally, we wait on the user shutting down the application. At this point we also
do the final validation of our processing by checking that all messages left 
a trace in the `msgRegistry` map. This is achieved via the `len(msgRegistry)`
vs `MSG_COUNT` test.
```go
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
    ctxCancel()
    <-time.After(3 * time.Second)
    // finally test we got all messages ACK-ed
    muReg.Lock()
    if len(msgRegistry) != MSG_COUNT {
        log.Printf("\033[91mERROR\033[0m missing ACK %d vs. %d", len(msgRegistry), MSG_COUNT)
    } else {
        log.Print("\033[92mOK\033[0m", " all messages were registered fine.")
    }
    muReg.Unlock()
    log.Println("EXIT")
```

## Publishing data
This implementation of `PublishMsg` is identical to the basic publisher example; 
no extra functionality was needed for implementing this demo.

## Consuming data
If the batch length is less than the 5 threshold then we simply acknowledge
the whole batch. Otherwise we split the received messages batch at the `idxPivot` place.
Then randomly decide which half of the batch gets acknowledged and which gets
put back on the queue.

```go
func MsgHandler(
        rnd *rand.Rand,
        mu *sync.Mutex,
        chReg chan grabbit.DeliveryPayload) grabbit.CallbackProcessMessages {

    return func(props *grabbit.DeliveriesProperties,
                        messages []grabbit.DeliveryData, 
                        mustAck bool, 
                        ch *grabbit.Channel) {
        
        if !mustAck {
            return
        }

        idxPivot := 2 * len(messages) / 3
        idxLast := len(messages) - 1
        firstDeliveryTag := messages[0].DeliveryTag
        pivotDeliveryTag := messages[idxPivot].DeliveryTag
        lastDeliveryTag := messages[idxLast].DeliveryTag

        if len(messages) < 5 {
            log.Printf("\n\t[%s] bulk ACK all deliveries [%04d - %04d] %s\n",
                props.ConsumerTag, firstDeliveryTag, lastDeliveryTag,
                BodySlice(messages, chReg),
            )
            ch.Ack(lastDeliveryTag, true)
        } else {
            mu.Lock()
            r := rnd.Int()
            mu.Unlock()
            // select one of the halves for Ack-ing and re-enqueue the other
            if r%2 == 0 {
                log.Printf("\n\t[%s] bulk ACK 1st deliveries [%04d - %04d] %s"+
                    "\n\t[%s] bulk NAK 2nd deliveries (%04d - %04d]\n",
                    props.ConsumerTag, firstDeliveryTag, pivotDeliveryTag,
                    BodySlice(messages[:idxPivot+1], chReg),
                    props.ConsumerTag, pivotDeliveryTag, lastDeliveryTag,
                )
                ch.Ack(pivotDeliveryTag, true)
                ch.Nack(lastDeliveryTag, true, true)
            } else {
                log.Printf("\n\t[%s] bulk NAK 1st deliveries [%04d - %04d]"+
                    "\n\t[%s] bulk ACK 2nd deliveries (%04d - %04d] %s\n",
                    props.ConsumerTag, firstDeliveryTag, pivotDeliveryTag,
                    props.ConsumerTag, pivotDeliveryTag, lastDeliveryTag,
                    BodySlice(messages[idxPivot+1:], chReg),
                )
                ch.Nack(pivotDeliveryTag, true, true)
                ch.Ack(lastDeliveryTag, true)
            }
        }
    }
}
```

## Handling the two slices of a batch
`BodySlice` is point where we pass each message to the registry book-keeping. 
There should be no duplicates in the registry map and an error would be logged
if that was the case. As for completeness of the registry map, we already 
covered this aspect at the end of main() when we compared the map length 
to the `MSG_COUNT`. These two tests combined give us pretty good assurance that
all our messages were eventually processed (ACK-ed).

```go
func HandleMsgRegistry(
        ctx context.Context,
        r map[string]struct{},
        mu *sync.Mutex,
        ch chan grabbit.DeliveryPayload) {
        
    mu.Lock()
    defer mu.Unlock()

    for {
        select {
        case <-ctx.Done():
            return
        case m, chAlive := <-ch:
            if !chAlive {
                return
            }
            if _, has := r[string(m)]; has {
                log.Printf("\033[91mERROR\033[0m duplicate;" +
                        " msg [%s] already ACK-ed!\n", string(m))
            } else {
                r[string(m)] = struct{}{}
            }
        }
    }
}

func BodySlice(messages []grabbit.DeliveryData, ch chan grabbit.DeliveryPayload) string {
    bodies := make([][]byte, len(messages))
    for n, msg := range messages {
        bodies[n] = msg.Body
        ch <- msg.Body
    }
    return string(bytes.Join(bodies, []byte(",")))
}
```
