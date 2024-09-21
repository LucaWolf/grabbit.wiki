## Scope
In this section we will cover an easier way of awaiting publish confirmations. 

All sources are available under the `examples/pub_deferred` folder.

## A simpler approach
In the [previous example](Awaiting-publish-delivery), we have covered a somewhat complicated way of awaiting deliveries confirmations by
injecting a proxy channel into the `OnNotifyPublish` callback. 

A more simpler way is to use (since ver 1.1.0) the provided `PublishDeferredConfirm()`, `PublishDeferredConfirmWithOptions()`
 and `AwaitDeferredConfirmation()` pair of methods. These make use of the native `amqp.PublishWithDeferredConfirmWithContext` and
`amqp.DeferredConfirmation` by providing simple wrappers for them.

Therefore, the sequence of posting and awaiting publishing condirmations simply follows this template:

```go
var (
    confirmation  *grabbit.DeferredConfirmation
    futureConfirm *grabbit.DeferredConfirmation
    err            error
    jobs           Publisher
)

futureConfirm, err = jobs.PublishDeferredConfirm(message)
confirmation = jobs.AwaitDeferredConfirmation(futureConfirm, 7*time.Second)

switch confirmation.Outcome { ... }
```

Since `AwaitDeferredConfirmation(d *DeferredConfirmation, tmr time.Duration)` returns the same `d` pointer, 
the same code could be written as:

```go
jobs := NewPublisher(...)
notification, err := jobs.PublishDeferredConfirm(message)
jobs.AwaitDeferredConfirmation(notification, 7*time.Second)

switch notification.Outcome { ... }
```

## Sample of sending messages

In this example we send and await publishing notifications one message at a time:
```go
const CONF_DELAY = 7 * time.Second

func PublishMsgOneByOne(pub *grabbit.Publisher, records int) {
    message := amqp.Publishing{}
    data := make([]byte, 0, 64)
    buff := bytes.NewBuffer(data)

    for i := 0; i < records; i++ {
        buff.Reset()
        buff.WriteString(fmt.Sprintf("one-by-one test number %04d", i))
        message.Body = buff.Bytes()

        // publish
        if conf, err := pub.PublishDeferredConfirm(message); err != nil {
            log.Println("publishing failed with: ", err)
        } else {
            // await confirmation and test its outcome
            switch pub.AwaitDeferredConfirmation(conf, CONF_DELAY).Outcome {

            // from an old message
            case grabbit.ConfirmationPrevious:
                log.Printf("\033[91m previous \033[0m message confirmed request [%04X] vs.response [%04X]." +
                  "TODO: keep waiting.\n",
                  conf.RequestSequence, conf.DeliveryTag)
            // base channel has not been put into confirm mode
            case grabbit.ConfirmationDisabled:
                log.  Println("Not in confirmation mode (no DeferredConfirmation available).")
            // ACK (publish confirmed)
            case grabbit.ConfirmationACK:
                log.Printf("[%s][%s] \033[92m%s\033[0m with request [%04X] vs. response [%04X]\n",
                  conf.ChannelName, conf.Queue, conf.Outcome, conf.RequestSequence, conf.DeliveryTag,
                )
            // NAK (publish negative acknowledgement)
            case grabbit.ConfirmationNAK:
                log.Printf("[%s][%s] \033[91m%s\033[0m with request [%04X] vs. response [%04X]\n",
                  conf.ChannelName, conf.Queue, conf.Outcome, conf.RequestSequence, conf.DeliveryTag,
                )
            // any other ConfirmationOutcome
            default:
                log.Printf("[%s][%s] \033[93m%s\033[0m with request [%04X] vs. response [%04X]\n",
                  conf.ChannelName, conf.Queue, conf.Outcome, conf.RequestSequence, conf.DeliveryTag,)
            }
        }
    }
}
```

Please note that we are not restricted to sequences of Publish-Await opearations. As long as we keep track of 
the original DeferredConfirmation we should be able to postpone the notificaiton handling. 
This example is more or less equivalent to the previous listing:
```go
func PublishMsgBulk(pub *grabbit.Publisher, records int) {
    message := amqp.Publishing{}
    data := make([]byte, 0, 64)
    buff := bytes.NewBuffer(data)
    
    // keep track of the future confirms
    confirmations := make([]*grabbit.DeferredConfirmation, records)

    // publish first
    for i := 0; i < records; i++ {
        buff.Reset()
        buff.WriteString(fmt.Sprintf("bulk test number %04d", i))
        message.Body = buff.Bytes()

        if conf, err := pub.PublishDeferredConfirm(message); err != nil {
            log.Println("publishing failed with: ", err)
        } else {
            confirmations[i] = conf
        }
    }    
    // then await confirmations
    for i := 0; i < records; i++ {
        conf := confirmations[i]
        // await & test outcome
        switch pub.AwaitDeferredConfirmation(conf, CONF_DELAY).Outcome {
        // from an old message
        case grabbit.ConfirmationPrevious:
            log.Printf("\033[91mprevious\033[0m message confirmed request [%04X] vs.response [%04X]." +
              "TODO: keep waiting.\n",
              conf.RequestSequence, conf.DeliveryTag)
        // base channel has not been put into confirm mode
        case grabbit.ConfirmationDisabled:
            log.Println("Not in confirmation mode (no DeferredConfirmation available).")
        // ACK (publish confirmed)
        case grabbit.ConfirmationACK:
            log.Printf("[%s][%s] \033[92m%s\033[0m with request [%04X] vs. response [%04X]\n",
                conf.ChannelName, conf.Queue, conf.Outcome, conf.RequestSequence, conf.DeliveryTag,
            )
        // NAK (publish negative acknowledgement)
        case grabbit.ConfirmationNAK:
            log.Printf("[%s][%s] \033[91m%s\033[0m with request [%04X] vs. response [%04X]\n",
                conf.ChannelName, conf.Queue, conf.Outcome, conf.RequestSequence, conf.DeliveryTag,
            )
        // any other ConfirmationOutcome
        default:
            log.Printf("[%s][%s] \033[93m%s\033[0m with request [%04X] vs. response [%04X]\n",
                conf.ChannelName, conf.Queue, conf.Outcome, conf.RequestSequence, conf.DeliveryTag,)
        }
    }
}
```
⚠️ Warning: `grabbit.DeferredConfirmation` **is not** concurent safe, therefore do not be tempted to start listening 
for completion on their pointers (`confirmations` here) before the values were actually created by `PublishDeferredConfirm()`.

