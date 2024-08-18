# Creating a Foritude BusRules Application
Fortitude BusRules is an actor framework designed to allow 100,000+ messages per second per queue to be sent to as many queues/threads (message pumps) as a machine has cores available.


The aim of this getting started should show you how to create an instance of BusRules, create some queues, create and deploy some rules and run and finishing up with analysis the throughput of the communication between the queues/threads/message-pumps.

Lets create a BusRules instance and discuss the configuration parameters available and what they mean and why you should care about them.

All examples found on this page can be found at,
[github.com/shwaindog/Fortitude/tree/main/src/Examples/Documentation/wiki/FortitudeBusRules/GettingStartedCreatingAnInstance](https://github.com/shwaindog/Fortitude/tree/main/src/Examples/Documentation/wiki/FortitudeBusRules/GettingStartedCreatingAnInstance)

Reminder I will interchange my use of Queues, Message Pumps and Threads throughout this introduction.  Just know that a queue has it's own consumer thread and that thread is a message pump processing enqueued messages/entries.

## Step 1 - Create and Launch BusRules
Code for step 1 can be found [here](https://github.com/shwaindog/Fortitude/tree/main/src/Examples/Documentation/wiki/FortitudeBusRules/GettingStartedCreatingAnInstance/Step-1)

---
```Step1Program.cs```

```c#
using FortitudeBusRules;
using FortitudeBusRules.BusMessaging.Pipelines;
using FortitudeBusRules.Config;
using FortitudeBusRules.Rules;


public class Step1Program
{
    public static int EventQueueSize   = 20_100;
    public static int DefaultQueueSize = 20_100;

    public static void Main(string[] args)
    {
        var busRulesConfig
            = new BusRulesConfig(new QueuesConfig(EventQueueSize, DefaultQueueSize, maxEventQueues: 1, maxWorkerQueues: 1));
        var busRules   = new BusRules();
        var messageBus = busRules.CreateMessageBus(busRulesConfig);
        Console.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Finished creating message bus");

        messageBus.Start();
        Console.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Finished starting message bus");
        messageBus.DeployDaemonRule(new HelloHelloRule()
                                  , new DeploymentOptions(messageGroupType: MessageQueueType.Event));

        Console.ReadKey();
        messageBus.Stop();
    }
}
```
---

and lets create the HelloHelloRule.cs which is called above

---
```HelloHelloRule.cs```

```c#
using FortitudeBusRules.Rules;

public class HelloHelloRule : Rule
{
    public override void Start()
    {
        Console.Out.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} -You say Hello");
    }

    public override void Stop()
    {
        Console.Out.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} -And I say Goodbye");
    }
}
```
---


Running this example should produce

---
```Console```

```console
11:15:25.245249 - Finished creating message bus
11:15:25.383531 - Finished starting message bus
11:15:25.618476 - You say Hello
11:15:25.629978 - And I say Goodbye
```
---

You will notice for the purpose of these examples no logging framework is being used and simple printing to console.  There are two reasons for this, first to keep the examples simple without introducing the overhead of explaining logging frameworks, but the main reason is that later on these examples will be memory profiled and most logging frameworks generate strings and other garbagy timer or metric events that would affect demonstrating zero garbage inter-thread queueing.

The first thing you'll probably notice about the example is that the HelloHelloRule runs both the start and stop methods.  This is because unless a rule subscribes to listen to events, launches a timer or tells BusRules to explicitly keep it alive then BusRules will infer that the rule has no reason to live and unload it.  This allows you to deploy Rules like jobs that run and then terminate automatically.

I have put clock times into the console messages so that you can get a sense of how long each step takes.  The more queues and larger queues you create the longer it takes to create the message bus.  Later examples will show you how to create more queues, but for now lets talk about the configuration used above.  BusRules logically seperates different tasks an application is to perform into different queues where each queue has different throughput requirements.  Since the Event queues are for high throughput no blocking work these queues have seperate configuration to the other queues.  The Event queues can be larger and have different wait parameters for when the consumer thread finds no messages (whether it should sleep, for how long or spin hot).

The other thing you'll notice is that the application has only specified a maximum of 1 Event queue and 1 worker queue.  Since BusRules is designed to make the most of your available multi-threading capability the default configuration will expand the queues upto a maximum of 10 Event and Worker queues each by default (limited by your available cores).  Even though this example doesn't need a queue of more than a few entries you will see that creating two queues of 20k entries each doesn't take more than 140 ms.  You can create a queue length upto to the maximum size you can create an object array as ultimately this is how the entries are stored.  The only thing you should know is that the actual queue size will be rounded up to the nearest base 2 number to enable bit mask cycling.

The call to
```c#
        messageBus.Start();
```
launches the each message pump thread.

and finally the call

```c#
        messageBus.DeployDaemonRule
            (new HelloHelloRule(), 
            new DeploymentOptions(messageGroupType: MessageQueueType.Event));
```

deploys the HelloHelloRule to the only Event Queue as a daemon rule.  The alternative to daemon rules are child rules which implies a parent.  Child rules life times are bounded by parent rule life time where as daemon rules live until Start has finished, all children have finished or a request to terminate has been received and has no parent life time limitations.
The other difference with daemon rules is that they will return to the deployer a deployment life time as soon as the daemon rule waits for it's first asynchronous response.  Child rules will only do this once the Rule start has completed.  Deployment lifetime can be used to undeploy or discover which queue a rule has been deployed to.

## Step 2 - Create two rules on seperate queues that can communicate

Lets expand our Program to first launch a bootstrap rule that will first load a listening rule on one thread that will respond to requests and from a rule on another thread.

Code for step 2 can be found [here](https://github.com/shwaindog/Fortitude/tree/main/src/Examples/Documentation/wiki/FortitudeBusRules/GettingStartedCreatingAnInstance/Step-2)


---
```StartingBootstrapRule.cs```

```c#
using FortitudeBusRules.BusMessaging.Pipelines;
using FortitudeBusRules.Rules;

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_2;

public class StartingBootstrapRule : Rule
{
    public override async ValueTask StartAsync()
    {
        var receivedRequestLatencyTimeRule = new ReceivedRequestLatencyTimeRule();
        await this.DeployChildRuleAsync(receivedRequestLatencyTimeRule, new DeploymentOptions(messageGroupType: MessageQueueType.Event));

        await this.DeployChildRuleAsync(new SingleRequestResponseRule(receivedRequestLatencyTimeRule)
                                , new DeploymentOptions(messageGroupType: MessageQueueType.Worker));
    }
}
```
---

You'll notice here that the Start method for this Rule is no longer  with the signature

```c#
void Start()
```

but is now

```c#
ValueTask StartAsync()
```

There are in fact three ways to start a rule with the last one not discussed here being

```c#
Task StartTaskAsync()
```

The base class of Rule by default has three overridable Start methods where StartAsync calls StartTaskAsync which calls Start.  Override the most appropriate Start method depending if you need a synchronoise start or need to wait on listener subscriptions or results from other rules or requests before performing your startup sequence.

Behind the scenes BusRules always invokes the StartAsync method as this is a way it can support Async startup in a no garbage fashion should it be required.

Note:  we deploy the listener to the Event Queue and the requester to the Worker queue.  This is purely to explicitly show that each of these rules are on different queues.  There are ways via DeploymentOptions of specifying that the rules should be on the same or different queues of the same type, but won't be discussed here.

and lets create the listening rule that will return the difference between the sent time and the time it processed the message.

---
```ReceivedRequestLatencyTimeRule.cs```

```c#
using FortitudeBusRules.Rules;
using FortitudeCommon.Chronometry;

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_2;

public class ReceivedRequestLatencyTimeRule : Rule
{
    public const string TimeSentRequestListenAddress = "Time.Sent.Request.Listen.Address";

    public override async ValueTask StartAsync()
    {
        await this.RegisterRequestListenerAsync<DateTime, TimeSpan>(TimeSentRequestListenAddress, ReceiveSentTimeAndReturnLatencyHandler);
    }

    private TimeSpan ReceiveSentTimeAndReturnLatencyHandler(DateTime sentTime) => TimeContext.UtcNow - sentTime;

    public override ValueTask StopAsync()
    {
        Console.Out.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Closing ReceivedRequestLatencyTimeRule");
        return base.StopAsync();
    }
}

```
---

First thing you'll notice this Rule does is register a listener for requests sent to the address "Time.Sent.Request.Listen.Address".  Listen address can be any unique string.

The other thing you will notice is that there is an await when registering a listener.  Since this rule is launched as a child rule it won't return the rule as started until it is listening to this address.

It also specifies the expected request payload type and the response time to be sent back to the requester.  You will see the method  ReceiveSentTimeAndReturnLatencyHandler matches this signature and is also passed in as the callback handler for these requests.

Finally this method gets the current time and substracts the payload time to return amount of time as a TimeSpan from when the message was sent to when request was received by the listener and returns that to the sender.

Now lets create the requester rule.

---
```SingleRequestResponseRule.cs```

```c#
using FortitudeBusRules.Rules;
using FortitudeCommon.Chronometry;

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_2;

public class SingleRequestResponseRule : Rule
{
    public override async ValueTask StartAsync()
    {
        await Console.Out.WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - Started running SingleRequestResponseRule");
        var listenerReceiveLatency = await this.RequestAsync<DateTime, TimeSpan>
            (ReceivedRequestLatencyTimeRule.TimeSentRequestListenAddress, TimeContext.UtcNow);
        await Console.Out.WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - Received the response from the listener.rule.  " +
                                         $"It took {listenerReceiveLatency.TotalMicroseconds} us for the listener to receive the request from the time it was sent. ");
    }

    public override ValueTask StopAsync()
    {
        Console.Out.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Closing SingleRequestResponseRule");
        return base.StopAsync();
    }
}
```
---

The above rule is making a request to the address "Time.Sent.Request.Listen.Address" the same address the listener above subscribed to listen for requests.

Finally lets update the Program class to launch the Bootstrap rule from a different queue and view the results.

---
```Step2Program.cs```

```c#
using FortitudeBusRules;
using FortitudeBusRules.BusMessaging.Pipelines;
using FortitudeBusRules.Config;
using FortitudeBusRules.Rules;

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_2;

public class Step2Program
{
    public static int EventQueueSize   = 20_100;
    public static int DefaultQueueSize = 20_100;

    public static void Main(string[] args)
    {
        Console.Write($"{DateTime.Now:hh:mm:ss.ffffff} - Started Step2 application in ");
        #if DEBUG
        Console.WriteLine("Debug build.");
        #else
        Console.WriteLine("Release build.");
        #endif
        var busRulesConfig
            = new BusRulesConfig(new QueuesConfig(EventQueueSize, DefaultQueueSize, maxEventQueues: 1, maxWorkerQueues: 1, requiredCustomQueues: 1));
        var busRules   = new BusRules();
        var messageBus = busRules.CreateMessageBus(busRulesConfig);
        Console.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Finished creating message bus");

        messageBus.Start();
        Console.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Finished starting message bus");
        messageBus.DeployDaemonRule(new StartingBootstrapRule()
                                  , new DeploymentOptions(messageGroupType: MessageQueueType.Custom));

        Console.ReadKey();
        messageBus.Stop();
    }
}
```
---

The key difference between Step1Program is the introduction and launch of the StartingBootsrapRule on a third "Custom" queue.  Custom queues are application specific queues seperate to Worker, Data Access, Networking or Event queues and allow applications to partition specific work away from other execution tasks.

When we launch and run this program we should get something similar to


---
```Console```

```console
07:25:06.714908 - Started Step2 application in Debug build.
07:25:07.895034 - Finished creating message bus
07:25:07.938945 - Finished starting message bus
07:25:08.306927 - Started running SingleRequestResponseRule
07:25:08.371423 - Received the response from the listener.rule.  It took 18715.3 us for the listener to receive the request from the time it was sent.
07:25:08.379550 - Closing SingleRequestResponseRule
```
---

Things to note in this output is that ReceivedRequestLatencyTimeRule never closes.  As long as it is subscribed to listen to an address for requests, is explicitly stopped or it's parent is stopped it will remain running.
The other thing you'll notice is that the response times and latencies are not living up to 100,000+ messages per second.  Partly this is because the first few messages require the creation of reused objects and the other part is that by default BusRules will pause message pumps when they have no messages to process.  But all of this is tackled in the next step.

## Step 3 - Configuring BusRules for high throughput load testing and measuring call times.

In today's cloud computing world you can pay by CPU time used and the typical requirements of running multiple services on a single machine so by default BusRules does not greedily spin and poll empty queues for entries to process.  If however latency or throughput is important and you are willing to keep your thread pumps in a constant state of readiness you can disable the empty queue sleep setting to get maximum reaction time and throughput capability.

Before we do that lets change the SingleRequestResponseRule into more of a load testing and time measurement Rule that will first prime the execution path and then measure average call latency and overall call times.

Code for step 3 can be found [here](https://github.com/shwaindog/Fortitude/tree/main/src/Examples/Documentation/wiki/FortitudeBusRules/GettingStartedCreatingAnInstance/Step-3)


---
```SingleRequestResponseTimeSendLoadTestRule.cs```

```c#
using System.Diagnostics;
using FortitudeBusRules.BusMessaging.Routing.SelectionStrategies;
using FortitudeBusRules.Messages;
using FortitudeBusRules.Rules;
using FortitudeCommon.Chronometry;

#endregion

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_3;

public class SingleRequestResponseTimeSendLoadTestRule : Rule
{
    private readonly Stopwatch stopWatch = new();
    private readonly IRule     targetRequestRule;

    private readonly TimeSpan[] timeSpanResultList = new TimeSpan[Step3Program.SingleNumMessagesToSend];

    public SingleRequestResponseTimeSendLoadTestRule(IRule targetRequestRule) => this.targetRequestRule = targetRequestRule;

    public override async ValueTask StartAsync()
    {
        // prime runtime
        await Console.Out
                     .WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - Started priming SingleRequestResponseTimeSendLoadTestRule for performance testing");
        for (var i = 0; i < Step3Program.SingleNumMessagesToSend; i++)
        {
            var listenerReceiveLatency = await this.RequestAsync<DateTime, TimeSpan>
                (ReceivedRequestLatencyTimeRule.TimeSentRequestListenAddress, TimeContext.UtcNow,
                 new DispatchOptions(RoutingFlags.TargetSpecific, targetRule: targetRequestRule));
            timeSpanResultList[i] = listenerReceiveLatency;
        }

        for (var i = 0; i < Step3Program.SingleNumMessagesToSend; i++) timeSpanResultList[i] = TimeSpan.Zero;
        var totalLatency                                                                = TimeSpan.Zero;
        await Console.Out.WriteLineAsync
            ($"{DateTime.Now:hh:mm:ss.ffffff} - Priming Finished" + (!Step3Program.LogStartOfEachRun ? " starting performance test.  ETA 40-120 s" : ""));
        for (var runNum = 0; runNum < Step3Program.NumberOfRuns; runNum++)
        {
            if (Step3Program.LogStartOfEachRun)
                await Console.Out.WriteLineAsync
                    ($"{DateTime.Now:hh:mm:ss.ffffff} - Started SingleRequestResponseTimeSendLoadTestRule performance testing " +
                     $"run number {runNum + 1} of {Step3Program.NumberOfRuns} runs");
            stopWatch.Start();
            for (var i = 0; i < Step3Program.SingleNumMessagesToSend; i++)
            {
                var listenerReceiveLatency = await this.RequestAsync<DateTime, TimeSpan>
                    (ReceivedRequestLatencyTimeRule.TimeSentRequestListenAddress, TimeContext.UtcNow,
                     new DispatchOptions(RoutingFlags.TargetSpecific, targetRule: targetRequestRule));
                timeSpanResultList[i] = listenerReceiveLatency;
            }
            stopWatch.Stop();
            for (var i = 0; i < Step3Program.SingleNumMessagesToSend; i++)
            {
                var listenerReceiveLatency = timeSpanResultList[i];
                totalLatency += listenerReceiveLatency;
            }
        }

        var totalMessagesSent = Step3Program.SingleNumMessagesToSend * Step3Program.NumberOfRuns;
        var averageLatency    = totalLatency / totalMessagesSent;

        var messagesPerSecond = 1_000L * totalMessagesSent / stopWatch.ElapsedMilliseconds;
        await
            Console.Out.WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - When sending {totalMessagesSent:###,###,##0} messages total execution time took " +
                                       $"{stopWatch.ElapsedMilliseconds:###,###,##0} ms or about {messagesPerSecond:###,##0} msgs/s.");
        await Console.Out.WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - The average time for a message to be received by a listening rule " +
                                         $"was {averageLatency.TotalMicroseconds} us");
    }

    public override ValueTask StopAsync()
    {
        Console.Out.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Closing SingleRequestResponseTimeSendLoadTestRule");
        return base.StopAsync();
    }
}
```
---

The above rule first primes the message bus by doing an untimed set of calls to the responding rule.  This will create the necessary number of simulataneous payloads and ValueTaskSource response objects that will be used when measuring actual performance further on in this Rule startup sequence.
Then this rule will for a specified number of runs send a specified number of messages both configured in Step3Program below and capture the result and then calculate the average execution time and listener receive latency time.
Finally this rule prints the results to the console.
The other thing this rule does differently is that it specifies which rule it wants to target.  This helps bus rules quickly route requests to a specific rule.  Without it, each request must go through the process of searching for rules subscribed to a particular topic.  This doesn't normally take much longer but is included here as a way to demonstrate another way BusRules can optimise local procedure calls (LPC).

The only change required to StartingBootstrapRule is to change the second rule from

```c#
        await this.DeployChildRuleAsync(new SingleRequestResponseRule()
                                      , new DeploymentOptions(messageGroupType: MessageQueueType.Worker));
```

to

```c#
        await this.DeployChildRuleAsync(new SingleRequestResponseTimeSendLoadTestRule(receivedRequestLatencyTimeRule)
                                      , new DeploymentOptions(messageGroupType: MessageQueueType.Worker));
```

No changes are required to ReceivedRequestLatencyTimeRule

and finally update your Program start to,


---
```Step3Program.cs```

```c#

using FortitudeBusRules;
using FortitudeBusRules.BusMessaging.Pipelines;
using FortitudeBusRules.Config;
using FortitudeBusRules.Rules;

#endregion

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_3;

public class Step3Program
{
    public static int EventQueueSize   = 20_100;
    public static int DefaultQueueSize = 20_100;
    
    public static int NumberOfRuns            = 100;
    public static int SingleNumMessagesToSend = 100_000;
    
    // If memory profiling ensure no console logging creates garbage
    public static bool LogStartOfEachRun = true;

    public static void Main(string[] args)
    {
        Console.Write($"{DateTime.Now:hh:mm:ss.ffffff} - Started Step3 application in ");
        #if DEBUG
        Console.WriteLine("Debug build.");
        #else
        Console.WriteLine("Release build.");
        #endif
        var busRulesConfig
            = new BusRulesConfig
                ( new QueuesConfig
                    (EventQueueSize, DefaultQueueSize, maxEventQueues: 1, maxWorkerQueues: 1
                    , requiredCustomQueues: 1, emptyEventQueueSleepMs:0, defaultEmptyQueueSleepMs:0));
        var busRules   = new BusRules();
        var messageBus = busRules.CreateMessageBus(busRulesConfig);
        Console.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Finished creating message bus");

        messageBus.Start();
        Console.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Finished starting message bus");
        messageBus.DeployDaemonRule(new StartingBootstrapRule()
                                  , new DeploymentOptions(messageGroupType: MessageQueueType.Custom));

        Console.ReadKey();
        messageBus.Stop();
    }
}
```
---

Here the changes are to introduce the two new constants NumberOfRuns and SingleNumMessagesToSend as well as adding two QueuesConfig parameters emptyEventQueueSleepMs:0, defaultEmptyQueueSleepMs:0.  The later two parameters tell BusRules that it should NOT put thread pump threads to sleep if it finds those queues empty.  This means the threads will stay active and spin hot until either the queue is shutdown or the message bus is.


---
```Console```

```console
08:27:42.714553 - Started Step3 application in Debug build.
08:27:43.786633 - Finished creating message bus
08:27:43.835378 - Finished starting message bus
08:27:44.100305 - Started priming SingleRequestResponseTimeSendLoadTestRule for performance testing
08:27:45.340021 - Priming Finished
08:27:45.340145 - Started SingleRequestResponseTimeSendLoadTestRule performance testing run number 1 of 100 runs
08:27:46.381641 - Started SingleRequestResponseTimeSendLoadTestRule performance testing run number 2 of 100 runs
...
08:29:26.763571 - Started SingleRequestResponseTimeSendLoadTestRule performance testing run number 99 of 100 runs
08:29:27.821738 - Started SingleRequestResponseTimeSendLoadTestRule performance testing run number 100 of 100 runs
08:29:28.865104 - When sending 10,000,000 messages total execution time took 103,453 ms or about 96,662 msgs/s.
08:29:28.865774 - The average time for a message to be received by a listening rule was 7.4 us
08:29:28.871631 - Closing SingleRequestResponseTimeSendLoadTestRule
```
---

What you'll notice about the results here is we are getting much closer to 100k+ messages per second while still running on a debug build.  Of course in reality your response rule will probably be doing more than calculating a time delta and returning it, but the good news is that we are not yet finished as there are further improvements that can be made to send a lot more messages per second from one queue to another queue.
At the end of the next section we will run the SingleRequestResponseTimeSendLoadTestRule in a release build with per run logging switched off to show a theoretical throughput limit.
Even though these results will be improved upon later lets take a minute to discuss what is happening here.  Two threads are communicating with each other with one sending on average 96k requests to another thread, waiting for that thread to respond before sending the next request ~96,000 times a second on a Debug build.


## Step 4 - Batch sending of requests and Bus Rules Load testing

While the previous step shows a great improvement in sending of requests to another queue rule, there is in fact a lot of gaps that both message pumps have while they wait for the other queue to process a message and send either a request or response onto the other queue again.
This step will produce the final version of the getting started example and also acts as some of the BusRules load testing code used to performance and memory profile BusRules.


Code for step 4 can be found [here](https://github.com/shwaindog/Fortitude/tree/main/src/Examples/Documentation/wiki/FortitudeBusRules/GettingStartedCreatingAnInstance/Step-4-Final)

Lets create a Batch message sending rule that is very similar to SingleRequestResponseTimeSendLoadTestRule but doesn't wait for a response from the listener rule before sending more requests.

---
```BatchTimeSendLoadTestRule.cs```

```c#
using System.Diagnostics;
using FortitudeBusRules.BusMessaging.Routing.SelectionStrategies;
using FortitudeBusRules.Messages;
using FortitudeBusRules.Rules;
using FortitudeCommon.Chronometry;

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_4_Final;

public class BatchTimeSendLoadTestRule : Rule
{
    private readonly Stopwatch stopWatch = new();
    private readonly IRule     targetRequestRule;

    private readonly ValueTask<TimeSpan>[] timeSpanValueTaskResultList = new ValueTask<TimeSpan>[Step4Program.BatchSendSize];

    public BatchTimeSendLoadTestRule(IRule targetRequestRule) => this.targetRequestRule = targetRequestRule;

    public override async ValueTask StartAsync()
    {
        // prime runtime
        await Console.Out.WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - Starting priming BatchTimeSendLoadTestRule for performance testing");
        for (var i = 0; i < Step4Program.BatchSendSize; i++)
        {
            var listenerReceiveLatency = this.RequestAsync<DateTime, TimeSpan>
                (ReceivedRequestLatencyTimeRule.TimeSentRequestListenAddress, TimeContext.UtcNow,
                 new DispatchOptions(RoutingFlags.TargetSpecific, targetRule: targetRequestRule));
            timeSpanValueTaskResultList[i] = listenerReceiveLatency;
        }

        for (var i = 0; i < Step4Program.BatchSendSize; i++)
        {
            var listenerReceiveLatency = await timeSpanValueTaskResultList[i];
            timeSpanValueTaskResultList[i] = new ValueTask<TimeSpan>(TimeSpan.Zero);
        }
        var averageLatency = TimeSpan.Zero;
        await Console.Out.WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - Priming Finished" +
                                         (!Step4Program.LogStartOfEachRun ? " starting performance test.  ETA 40-120 s" : ""));
        stopWatch.Start();
        var messageCountBase = 0;
        for (var runNum = 0; runNum < Step4Program.NumberOfRuns; runNum++)
        {
            messageCountBase = runNum * Step4Program.BatchNumMessagesToSend;

            if (Step4Program.LogStartOfEachRun)
                await Console.Out.WriteLineAsync
                    ($"{DateTime.Now:hh:mm:ss.ffffff} - Started BatchTimeSendLoadTestRule performance testing " +
                     $"for run number {runNum + 1} of {Step4Program.NumberOfRuns} runs");
            for (var i = 0; i <= Step4Program.BatchNumMessagesToSend; i++)
            {
                if (i > 0 && i % Step4Program.BatchSendSize == 0)
                {
                    stopWatch.Stop();
                    var iStart = i - Step4Program.BatchSendSize;
                    for (var j = 0; j < Step4Program.BatchSendSize; j++)
                    {
                        var getResult = await timeSpanValueTaskResultList[j];
                        averageLatency = (averageLatency * (messageCountBase + iStart + j) + getResult) / (messageCountBase + iStart + j + 1);
                        timeSpanValueTaskResultList[j] = new ValueTask<TimeSpan>(TimeSpan.Zero);
                    }
                    stopWatch.Start();
                    if (i == Step4Program.BatchNumMessagesToSend) break;
                }
                var listenerReceiveLatency = this.RequestAsync<DateTime, TimeSpan>
                    (ReceivedRequestLatencyTimeRule.TimeSentRequestListenAddress, TimeContext.UtcNow,
                     new DispatchOptions(RoutingFlags.TargetSpecific, targetRule: targetRequestRule));
                timeSpanValueTaskResultList[i % Step4Program.BatchSendSize] = listenerReceiveLatency;
            }
        }
        stopWatch.Stop();
        var totalMessagesSent = Step4Program.BatchNumMessagesToSend * Step4Program.NumberOfRuns;
        var messagesPerSecond = 1_000L * totalMessagesSent / stopWatch.ElapsedMilliseconds;
        await
            Console.Out.WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - When sending {totalMessagesSent:###,###,##0} messages total execution time took " +
                                       $"{stopWatch.ElapsedMilliseconds:###,###,##0} ms or about {messagesPerSecond:###,##0} msgs/s.");
        await Console.Out.WriteLineAsync($"{DateTime.Now:hh:mm:ss.ffffff} - The average time for a message to be received by a listening rule " +
                                         $"was {averageLatency.TotalMicroseconds} us");
    }

    public override ValueTask StopAsync()
    {
        Console.Out.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Closing BatchTimeSendLoadTestRule");
        return base.StopAsync();
    }
}
```
---

You'll notice that in both LoadTestRules no use of Lists or foreach IEnumerables are being used.  You will see why down below when we discuss the Memory profiling at the end of this section but needless to say it is to avoid creating IEnumerator objects that are a source of garbage.

Lets change the bootstrap rule to select which LoadTestRule to run.

---
```StartingBootstrapRule.cs```

```c#
using FortitudeBusRules.BusMessaging.Pipelines;
using FortitudeBusRules.Rules;

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_4_Final;

public class StartingBootstrapRule(TestToPerform testToPerform) : Rule
{
    public override async ValueTask StartAsync()
    {
        var receivedRequestLatencyTimeRule = new ReceivedRequestLatencyTimeRule();
        await this.DeployChildRuleAsync(receivedRequestLatencyTimeRule, new DeploymentOptions(messageGroupType: MessageQueueType.Event));

        switch (testToPerform)
        {
            case TestToPerform.BatchRequestResponse:
                this.DeployDaemonRule(new BatchTimeSendLoadTestRule(receivedRequestLatencyTimeRule)
                                    , new DeploymentOptions(messageGroupType: MessageQueueType.Worker));
                break;
            case TestToPerform.SingleRequestResponse:
                this.DeployDaemonRule(new SingleRequestResponseTimeSendLoadTestRule(receivedRequestLatencyTimeRule)
                                    , new DeploymentOptions(messageGroupType: MessageQueueType.Worker));
                break;
        }
    }
}
```
---

There are no changes required to either ReceivedRequestLatencyTimeRule or SingleRequestResponseTimeSendLoadTestRule.

Finally lets change the launching program to select which load test to run.

---
```Step4Program.cs```

```c#
using FortitudeBusRules;
using FortitudeBusRules.BusMessaging.Pipelines;
using FortitudeBusRules.Config;
using FortitudeBusRules.Rules;
using FortitudeCommon.Monitoring.Logging;

namespace Fortitude.Examples.Documentation.Wiki.FortitudeBusRules.GettingStarted.Step_4_Final;

public enum TestToPerform
{
    BatchRequestResponse
  , SingleRequestResponse
}

public class Step4Program
{
    public static int EventQueueSize   = 20_100;
    public static int DefaultQueueSize = 20_100;

    public static int NumberOfRuns            = 100;
    public static int BatchNumMessagesToSend  = 100_000;
    public static int SingleNumMessagesToSend = 100_000;
    public static int BatchSendSize           = 10_000;

    // If memory profiling ensure no console logging creates garbage
    public static bool LogStartOfEachRun = false;


    private static TestToPerform testToPerform = TestToPerform.BatchRequestResponse;

    public static void Main(string[] args)
    {
        Console.Write($"{DateTime.Now:hh:mm:ss.ffffff} - Started Step4 application in ");
        #if DEBUG
        Console.WriteLine("Debug build.");
        #else
        Console.WriteLine("Release build.");
        #endif

        NoOpLoggerFactory.StartWithNoOpLoggerFactory = true;

        var busRulesConfig
            = new BusRulesConfig
                (new QueuesConfig
                    (EventQueueSize, DefaultQueueSize, maxEventQueues: 1, emptyEventQueueSleepMs: 0
                    , requiredCustomQueues: 1, defaultEmptyQueueSleepMs: 0, maxWorkerQueues: 1));
        var busRules   = new BusRules();
        var messageBus = busRules.CreateMessageBus(busRulesConfig);
        Console.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Finished creating message bus");

        messageBus.Start();
        Console.WriteLine($"{DateTime.Now:hh:mm:ss.ffffff} - Finished starting message bus");
        messageBus.DeployDaemonRule(new StartingBootstrapRule(testToPerform)
                                  , new DeploymentOptions(messageGroupType: MessageQueueType.Custom));

        Console.ReadKey();
        messageBus.Stop();
    }
}
```
---

Since we are about to do the final performance runs and writing to the console will affect performance by default the LogStartOfEachRun is set to false.

Running the application on a Debug build should produce something similar to,

---
```Console```

```console
10:15:06.521811 - Started Step4 application in Debug build.
10:15:07.062271 - Finished creating message bus
10:15:07.203358 - Finished starting message bus
10:15:07.586649 - Starting priming BatchTimeSendLoadTestRule for performance testing
10:15:07.702947 - Priming Finished starting performance test.  ETA 40-120 s
10:16:10.741691 - When sending 10,000,000 messages total execution time took 59,070 ms or about 169,290 msgs/s.
10:16:10.742371 - The average time for a message to be received by a listening rule was 601.5 us
```
---

It is interesting here that in Debug mode the listener can not keep up with the rate the messages are being sent and the average receive latency now includes time to pull and process multiple messages off the queue.

Now you can see that we've surpassed the 100k+ messages per second mark just on a Debug build.  Lets switch to Release build a see a theoretical maximum throughput.

---
```Console```

```console
10:18:05.546244 - Started Step4 application in Release build.
10:18:06.292245 - Finished creating message bus
10:18:06.415606 - Finished starting message bus
10:18:06.676245 - Starting priming BatchTimeSendLoadTestRule for performance testing
10:18:06.781077 - Priming Finished starting performance test.  ETA 40-120 s
10:18:33.150314 - When sending 10,000,000 messages total execution time took 25,132 ms or about 397,899 msgs/s.
10:18:33.151512 - The average time for a message to be received by a listening rule was 11.9 us
```
---

In release mode the listener can now keep up with the rate the messages are being sent so the average receive latency is much lower.

Wow! 397K calls per second to another thread and getting a response with an average send time to the listener of 12 µs.
And that's just between two queues.

Lets switch back to the SingleRequestResponseTimeSendLoadTestRule and time that on the release build by setting.


```c#
    private static TestToPerform testToPerform = TestToPerform.BatchRequestResponse;
```

to


```c#
    private static TestToPerform testToPerform = TestToPerform.SingleRequestResponse;
```

in Step4Program.

Running should produce something similar to,

---
```Console```

```console
10:24:39.224398 - Started Step4 application in Release build.
10:24:39.891324 - Finished creating message bus
10:24:39.984992 - Finished starting message bus
10:24:40.309307 - Started priming SingleRequestResponseTimeSendLoadTestRule for performance testing
10:24:41.257083 - Priming Finished starting performance test.  ETA 40-120 s
10:25:31.121303 - When sending 10,000,000 messages total execution time took 49,823 ms or about 200,710 msgs/s.
10:25:31.122275 - The average time for a message to be received by a listening rule was 2.9 us
```
---

Ok now even Request Response before sending another request is at 200k+ messages per second which is about half of the batch messages per second, but the latency per message is now under 3 µs.

Of course in reality your sending rules and receiving rules might need to do some calculations or go to a third queue to perform some I/O, but what this should highlight is the throughput limits of BusRules and how you can build highly asynchrounous and reactive code applications by parititioning your application.

You might also be wondering what CPU the above code was run on so here it is,

AMD Ryzen 7 2700X Eight-Core Processor            3.70 GHz

Finally a quick snapshot of the memory allocations for both the Batch and SingleRequestResponse using JetBrains excellent dotMemory tool to show how memory is changing.


### Batch Send Memory Profile
[dotMemory profile of BatchRequestResponse](docs/wiki/images/BatchTimeSendLoadTestdotMemoryProfile.gif)


### Single Request Response Memory Profile
[dotMemory profile of Single Request Response](docs/wiki/images/SingleRequestResponseLoadTestdotMemoryProfile.gif)


The key thing to note about both these memory profiles is that the dispatching between threads does not generate any discarded heap allocations when making requests to other threads.