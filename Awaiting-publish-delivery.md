## Scope
In this section we will cover how to send messages and await server confirmation of their successful publishing.

All sources are available under the `examples/publisher_await_delivery` folder.

✋ this version is rather complicated. Users are encouraged to adopt the method described in the friendlier ⛵ [update](Awaiting-publish-delivery-native).

## Enhancing the publish notification callback
Since the grabbit library does not expose the inner `chan amqp.Confirmation` as obtained via the low level `amqp.NotifyPublish()`,
 the trick here is to tap into the publishing callback and forward the received notifications to our desired time aware coroutine. 
 This we can achieve via a proxy `confCh` golang channel, hence wrapping the original `OnNotifyPublish` 
 (see simple publishing example).

```go
func OnNotifyPublish(confCh chan amqp.Confirmation) grabbit.CallbackNotifyPublish {
    return func(confirmation amqp.Confirmation, ch *grabbit.Channel) {

        log.Printf("callback: post [%04d] confirmed status [%v] from [%s][%s]\n",
            confirmation.DeliveryTag,
            confirmation.Ack,
            ch.Name(),
            ch.Queue())

        select {
        case confCh <- confirmation:
        default: // no more capacity in 'ch'
            log.Println("confirmation channel out of bandwidth")
        }
    }
}
```

## The _main_ function
By now one should be familiar with the `NewConnection()`, `NewPublisher()` and the 
associated boiler plate code, so will just skip listing them.
Otherwise please refer to the [basic publisher](Basic-publisher.md) example.
Instead, we will only demonstrate waiting for individual deliveries for a specified timer allowance.

The point to notice here is how we pass the `confCh` around both the notification callback and data sending routines:
```go
// define the proxy between the confirmations callback and awaiting routine
confCh := make(chan amqp.Confirmation, 10)
// pass the extended style callback
publisher := grabbit.NewPublisher(conn, pubOpt,
    grabbit.WithChannelOptionNotifyPublish(OnNotifyPublish(confCh)),
    // then
    // grabbit.WithChannelOptionContext(ctxMaster),
    // grabbit.WithChannelOptionName(ChannelName),
    // grabbit.WithChannelOptionTopology(topos),
    // grabbit.WithChannelOptionNotification(pubStatusChan),
    // etc...
)

if !publisher.AwaitAvailable(30*time.Second, 1*time.Second) {
    log.Println("publisher not ready yet")
    ctxCancel()
    <-time.After(7 * time.Second)
    log.Println("EXIT")
    return
}

PublishMsg(confCh, publisher, 0, 5)
```

## Posting and awaiting confirmation
Now we can block the application flow on waiting post confirmations for each message by
calling `AwaitPublishConfirmation()` after each `Publish()`:

```go
func PublishMsg(confCh chan amqp.Confirmation, publisher *grabbit.Publisher, start, end int) {
    message := amqp.Publishing{}
    data := make([]byte, 0, 64)
    buff := bytes.NewBuffer(data)

    for i := start; i < end; i++ {
        // build the message
        <-time.After(1 * time.Second)
        buff.Reset()
        buff.WriteString(fmt.Sprintf("test number %04d", i))
        message.Body = buff.Bytes()
        log.Println("going to send:", buff.String())

        nextSeqNo := publisher.Channel().GetNextPublishSeqNo()
        // publish
        if err := publisher.Publish(message); err != nil {
            log.Println("publishing failed with: ", err)
        } else {
            // then wait for confirmation
            confirmation := AwaitPublishConfirmation(nextSeqNo, confCh, 7*time.Second)
            log.Printf("confirmation: [%s] for req.[%04X] with rsp.[%04X]\n",
                confirmation.Outcome,
                confirmation.ReqSequence,
                confirmation.RspSequence)

            if confirmation.ReqSequence != confirmation.RspSequence {
                log.Println("FIXME! how do we recover from this?")
            }
        }
    }
}
```

where the actual waiting routine is simply reading from the proxy `confCh` channel:

```go
type ConfirmationOutcome int

//go:generate stringer -type=ConfirmationOutcome  -linecomment
const (
    ConfirmationTimeOut ConfirmationOutcome = iota // no timely response
    ConfirmationClosed                             // data channel is closed
    ConfirmationACK                                // publish confirmed by server
    ConfirmationNAK                                // publish negative acknowledgement
)

type ConfirmationData struct {
    Outcome     ConfirmationOutcome // acknowledgment received stats
    ReqSequence uint64              // DeliveryTag of our request
    RspSequence uint64              // DeliveryTag of the notification
}

func AwaitPublishConfirmation(
      seqNo uint64,
      confCh chan amqp.Confirmation,
      tmr time.Duration) ConfirmationData {
    
    result := ConfirmationData{
        ReqSequence: seqNo,
    }

    select {
    case <-time.After(tmr):
        result.Outcome = ConfirmationTimeOut
        return result
    case confirmation, ok := <-confCh:
        if !ok {
            result.Outcome = ConfirmationClosed
            return result
        }
        // can we get out of sync reports: delays, re-posts, etc?
        result.RspSequence = confirmation.DeliveryTag
        // do something useful here
        if confirmation.Ack {
            result.Outcome = ConfirmationACK
        } else {
            result.Outcome = ConfirmationNAK
        }
    }
    return result
}
```
