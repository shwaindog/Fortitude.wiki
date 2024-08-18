Welcome to the Fortitude wiki!

# Introduction to the Fortitude Toolkit
Fortitude is an extraction of ideas as tools and frameworks built over years of working in time sensitive, highly parallel market trading environments.  It provides a suite of Low/Zero Garbage tools for you to build trading algorithms, order routers, venue adapters that can talk to each other without generating lots of ephemeral objects on the heap that eventually needs to pause the application while it performs garbage collection.  While some of the objects here a specific to market trading applications there is no reason any highly responsive application that cares about microsecond communication servers can't be developed using the tools and examples found in this toolkit.

It is provided under an MIT license and comes with a comprehensive suit of MSTest Unit tests to provide you with the ability to tweak, tune and alter the library as if it were your own.

One of the goals of this project is to provide a comprehensive suite of unit, component and build tests to ensure that you don't need to spend time debugging this library to perform low latency high frequency messaging.  But like all code you should test your applications to assert it performs as expected.

It is not a FIX engine for decoding FIX messages.  It can publish the quotes and execution messages from your FIX adapters to other applications in your network and provide a standard representation of Quotes and Orders between or adapters.

## What is it and why should I use it
There are three majour reasons to use this library.
1. Creating low garbage event and efficent messaging servers (market orders, pricing aggregators or venue adapters for example)
2. Creating highly asyncronous code using Fortitude BusRules without locking
3. Creating and reacting to lots of events in a time sensitive fashion.  Network monitoring, website metrics or any application that needs to process thousands of asynchronous events per second.

## Overview of Library Features and Tools

## Why a focus on Reusing Objects
.NET is a memory managed environment where abandoned object allocations will be automatically detected and cleaned up for you.  In most applications this simplifies the coding by allowing the programmer to re-assign variables and let the runtime to detect which objects are reachable and which are not and perform cleanup.   You will often hear that for really performant code you should use a langauge like C, C++ or some other non-memory managed environment for critical applications.  This is because these lanaguages mandate that you manage your own memory or face a memory leak which would inevitably lead to a system crash.  By managing your own allocations in a managed environment you can achieve the similar speeds as C++ by avoiding the dreaded Garbage Collection thread freezing or application while it performs a cleanup.  The the added advantage of writing your performant code in a .NET lanaguage though is that if you do forget to deallocate an object instead of crashing with a memory leak you're punished with a less servere Garbage Collection pause.

Even if .NET had Zero Garbage collection time, minimising heap sizes helps to keep the CPU cache loaded with the relevant memory required to perform its operations without having to pause and wait for RAM or worse Swapped virtual RAM to be loaded.  This drastically improves execution performance.
But just like how Garbage collection comes with a cost, reusing objects comes with the cost of a little additional complexity and understanding for the programmer.

Like all things in this library this is optional consideration.  If you are not fussed by Garbage Collection pauses then you are free to ignore object reference counting and recycling and just use the parts of the library that you choose to.

## Actor bus and Rules Framework (Fortitude BusRules)
Queueing is more efficient than a made rush of me first.  You see this example in real life all the time, with people queueing to enter a bus, or during a fire escape drill when different levels of the building are queued to exist the building.  The same is true in parallel computing, when a shared state must service many asynchronous requests it is faster to queing each request rather than protect the request with a lock and allow each thread to try to greedily attempt to grab the lock and access the shared state.

.NET is a great platform for building highly parallel applications similar to Java but it lacks a few good frameworks that Java has.  One such great framework is an asynchronous Actor model similar to the Eclipse Foundation's Vertx library which provides a great way to make the best use of multiple CPU cores by creating Vertx event and worker message queues to allow you to write servers that are highly parallel without the complexity of having to manage Thread or memory synchronization logic by allowing you to load units of work into a thread message pump where all messages sent to code to be marshalled onto the same thread.

This works similar to the Windows message pump and how windows operations must all be done on a single thread as thread locking, blocking and synchronisation work in highly parallel systems can end up taking the bulk of your execution time.
Fortitude BusRules is built as a .NET first Actor Bus Framework to take advantage of ValueTasks.  It can pool ValueTaskSource and reuse them to allow you to write async await without generating object Garbage and allow you to write async enabled code seemlessly without having to capture and inspect Tasks or ValueTasks for completion.  It uses a cut down LMAX disruption ring technique to queue messages without using locking to quickly queue each message onto the approprate event queue effectively turning all your threads into Windows UI message pump threads.

[Goto Fortitude Bus Rules Overview](FortitudeBusRules/BusRulesOverview.md)

## Market Pricing Library
Much like how early C++ never had a common standard for String this lead to re-implentation of all higher level dependent libraries.  This is effectively what happens with Market Quotes.  Every company that deals with Stocks, Currencies, Futures or Options builds their own Quote representation.  This means they must then build their own serialization, storage, bespoke aggregator, order routers, venue adapters to support that representation of a Price.
By providing an Open Source standard representation of Quote these higher level constructions can be made available either via this library or any who chooses to use a standard representation of Quotes.  Other advantages of seceding your own representation of quote is that you are no longer burdened by writing, maintaining, testing your own serialization and storage of quote.
So you're probably wondering if this representation of Quote will suite your particular company.  The following is a summary of the features supported by Fortitude quotes.

    1. Varying levels of details depending on data transmission requirements
       a. Single decimal value (Market Mid, Moving Average)
       b. Level 1 Quote - Top of Book Bid and Ask values
       c. Level 2 Quote - Depth of Book layers with Volume and optional Value Date, Trader Name/Id, Trader Volume, Executable 
          or Indicative, Market Source Id,  customizable enum (tenor/future dates)  
       d. Level 3 Quote - Market last traded information with last Traded price and optional last traded Volume, Paid or Given and
          Trader Name.
    2. Efficient dedicated serialization focusing on minimising the amount of data sent over the wire or to disk.
        a. Using dictionary compression to minimise duplicating sending repeated String instances over the wire
    3. Serialization compatibility between detail levels.  Publish a Level 3 Quote, client can deserialize as Level 1.
    4. Delta quote updating.  Only send changes from the previous published quote to minimise network bandwidth
    5. UDP multi-casting to allow venue adapters or aggregators to publish quotes to multiple sources simulataneously and allowing
        client snapshot request to resync if a delta update is missed or dropped by the network
    6. Time series recording to disk.  Allow venue adapters, clients to write quotes and deltas to disk via memory mapped files 
        to compressed buckets for debugging or replay purposes.
    7. Quotes are Reusable Objects so allocating and dispatching instances to other threads is memory efficient in reducing the 
        number allocated instances and removing them as a reason for triggering a garbage collection.    

Both the network client and server exist as Fortitude BusRules implementation and standalone client/server.

## Market Execution Library
There is the counterpart to market pricing it offers a compact Order submission, Execution Update and Trade Information objects in memory efficient manner.  It takes advantage of object recycling and offers order history and auto-cancellation on loss of connection.  Serialization is done via dictionary compression via marking object properties with C# attributes and is flexible enough to be used for new objects or altering existing definitions.
The object serializer works very similarly to Protobufs in that it uses Id based identifiers to delimit field values, it differs in that it is integrated into C# by letting you define your types in C# and use Attributes to annotate properties with the ID values.

Currently the only implementation of the client and server is as a standalone component, but plans exist to integrate this with Fortitude BusRules Actor framework as part of providing all components under a single development model.

## Lightweight Lock and Garbage Free Data structures
A lot of the .NET framework data structures protect asynchronous access via locks.  This is appropriate if you don't know how an object will be accessed.  If however you write your code similar to any UI control framework in a lock free and synchronous manner having these locks on data structures adds to latency or worse hitting the lock and putting your thread to sleep un-necessarily (e.g. two readers on different threads).  To allow efficient object pooling in Fortitude a different approach of using atomic conditional switching along with re-attempts is used to provide lock and garbage free pooling and asynchronous borrowing and returning of objects to the pool.  These data structures are the ones used to build the Actor Framework, Pricing and Execution components of this library.

Lock free queueing using LMAX disruption technology allows you to enqueue messages from one or multiple threads and have the consuming thread read the message without either of them needing to hit locks or create cache-line thrashing.  This technology and adapter is used by Fortitude Actor Framework to allow each queue to communicate with each other in an efficient, non-locking and contention based fashion.

As well as these two key re-implementations of .NET framework queues and pools a suite of reference counted recyclable, enumerators, lists and mutable strings objects are provided to help you minimise the amount of garbage and memory consumed by your application.  If you are not building a trading application and would like to build garbage free C# these tools and libraries may interest you.

All these data structures exist with examples as they were created to support development of the Actor Bus Framework or the Pricing or Execution components.

## Market Indicators
This is the newest addition to Fortitude Library and currently under the most development.  The indicators are the only part of the library that mandates use of Fortitude BusRules to use the library components.  This is because indicators should be generated off of the pricing thread and require a large amount of asynchrous waiting (waiting to load previous prices on startup or generating historical values).
Indicators can publish values such as Candles, moving averages or Oscillators.  
Currently there are two indicators.
1. Candels (PricePeriodSummary)
    a. Live
    b. Historical
2. Live Short Period Weighted Moving Average (<= 30 mins)

The next few months should see the completion of 
* Live Long Period Weighted Moving Average (> 30 mins)
* Historical Moving Average
* Peak and Trough Identification

## Example Applications
I plan to create an example Venue Adapter and Trading application and Data recording to demonstrate how to use Fortitude Pricing, Execution and BusRules to create a distributed trading application that could connect to multiple venues.





