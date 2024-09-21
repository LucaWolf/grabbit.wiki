## Scope
In this section we will cover how to get started with the library and create an initial client. 

## Setup
All sources are available under `examples/connection` folder. If you work outside the library's workspace (as in your own separate project) you may want to start a fresh `go mod init connection` or at least remove the local `replace github.com/LucaWolf/grabbit => ../../../grabbit` overwrite in the `go.mod` file.

Also, for convenience, you may want to run a local `podman run --rm -d -p 5672:5672 -p 15672:15672 --name some-rabbit rabbitmq:management` instance so your application would have some service to talk to.

Importing modules dependencies into the project should be done automatically by your IDE of choice. If that was not the case, you would need adding at a minimum (apart of the usual fmt, os, logs, json and the rest) the original `amqp` library and `grabbit` module as:

```go
import (
    grabbit "github.com/LucaWolf/grabbit"
    amqp "github.com/rabbitmq/amqp091-go"
)
```

## The _main_ function
Let's start by defining a reporting channel used by the library to report various events (like for example connection up or down) as they happen. The channel of choice is buffered to minimise the chance of skipping reports. As an implementation detail, the library will not lock on sending! If the channel capacity were exceeded then it will simply discard the notification and you application will have missed that event.

In terms of allocating an accommodating capacity, it depends on how busy your application is and the runtime capability of giving your event processer goroutine a fair running chance. I'd say that 80% of the total estimated usage (5 times the number of active at any time connections and channels sharing it) should be enough to guarantee not missing notifications. For example, assuming the application uses a single connection shared by two publishers and five consumers, a total of 80% * 5 * (1 + 2 + 5) = 32 should do.

```go
func main() {
    connStatusChan := make(chan grabbit.Event, 32)

    // capture status notifications and perform desired actions based on this
    // like e.g. cancel the global context, adjust metrics, exit the app... 
    // whatever your requirements fancy
    go func() {
      for event := range connStatusChan {
        log.Print("notification: ", event)
        // process any event by combo of .SourceType, .SourceName and .Kind
      }
    }()
}
```
Note that connections, channels and queues infrastructure (topology) recovery are done automatically within the grabbit module, 
 no need to worry about those within the events processing coroutine.

The next step is to initiate an actual connection as:
```go
conn := grabbit.NewConnection(
    "amqp://guest:guest@localhost", amqp.Config{},
    grabbit.WithConnectionOptionName(ConnectionName),
    grabbit.WithConnectionOptionNotification(connStatusChan),
    grabbit.WithConnectionOptionDown(Down),
    grabbit.WithConnectionOptionUp(Up),
    grabbit.WithConnectionOptionRecovering(Reattempting),
)
```
Notice how we passed a list of `WithConnectionOption_` for the `optionFuncs ...` parameter. Thus we have assigned a `ConnectionName` label for this connection (tag that will come up in status Events and Up/Down/Reattempting callbacks), the status events receiving channel `connStatusChan` and a few callbacks which perform a similar function to the status events. Another interesting option to use is `WithConnectionOptionContext`, which can be pretty helpful for forcing a global disconnect by cancelling the passed context. All these `optionFuncs` are optional as the library will default to using non-intrusive options and values.

Finally, for the purpose of observing some up/down activity, we block the application awaiting a CTRL-C (sigint) from the user:

```go
defer func() {
    fmt.Println("app closing connection and dependencies")

    if err := conn.Close(); err != nil {
      log.Print("cannot close conn: ", err)
    }

    // reconnect loop should be dead now
    <-time.After(15 * time.Second)
}()

// block main and await for the shutdown signal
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
During the `defer` we may notice a handful of traces from the status events handle and the equivalent callbacks. But the overall expected behavior is that after those final shutdown style traces and during the time left out of those 15 seconds, no more traces (in particular automated reconnection attempts) should be observed. That is because of the `conn.Close()` call stopping cleanly the connection manager.

## Callbacks and globals
The final step is to provide an implementation (outside _main_) for those dependencies we have used in the `WithConnectionOption_` choices:

```go
var (
    ConnectionName = "conn.main"
)

// implements CallbackWhenDown
func Down(name string, err grabbit.OptionalError) bool {
    log.Printf("callback_down: {%s} went down with {%s}", name, err)
    return true
}

// implements CallbackWhenUp
func Up(name string) {
    log.Printf("callback_up: {%s} went up", name)
}

// implements CallbackWhenRecovering
func Reattempting(name string, retry int) bool {
    log.Printf("callback_redo: {%s} retry count {%d}", name, retry)
    return true
}
```
Some connection option callbacks are designed to allow closing the connection if so desired (for whatever application side business logic reasons). 
A `true` return value unlocks the recovery (unless shutdown not fatal or explicit by application) whilst a `false` return forces the connection to shut down 
(cascading down to all their channel dependencies) and also terminates the connection manager coroutine.

Similarly to the status events processing coroutine, all recoveries are done automatically 
inside the grabbit module and there is no need to worry about that within your callbacks implementation. 
They are more designed for providing an insight into the current status and consider some decision factors from the application side 
(e.g. counting the number of attempted reconnects for a desired time span and applying some circuit breaker logic, etc.)


