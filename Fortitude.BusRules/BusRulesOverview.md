# Fortitude BusRules Wiki

Fortitude BusRules is a .NET Actor Bus Framework inspired from the Eclipse Foundation's Vertx library but built from scratch to support native .NET async await using ValueTask and allows Zero Garbage messaging between Queues (aka Message Pumps).  The framework is built ontop of Fortitude Common and Fortitude IO libraries and take advantage of Zero locking data structures to support as fast a possible communication between Queues.

## Why should I use an Actor Framework
Locking shared state is expensive.  If you hit a lock that another thread has taken the operating system can put your thread to sleep for upto >= ~20ms.  This might be fine if you only ever hit a share state once every 10s, but if say you are dealing with multiple market prices every 1ms the cost of putting your thread to sleep while it waits for the shared state means that you are no longer able to process your data as fast as it arrives.
What actor frameworks provide are dedicated message pumps for each of your available CPU Cores and the ability to deploy objects/Actors ( refered to as Rules in Fortitude incarnation) with their own shared state and ability to listen to requests and send requests to other actors.
What seperates Fortitude BusRules from other Actor frameworks is the focus on speed of transfer between queues and the ability to send Zero Garbage messages to other queues.  Garbage Collection is another unacceptable pause that most trading applications and computer games try to avoid and can typically stop your application depending on your heap size any where from 20ms > 100+ ms depending on the number of objects and the generation of the heap being collected.
While Foritude BusRules was built for Market Pricing and Trading purposes any application that needs to send 200,000 +s of messages per second to other state based items can use this Framework.  It is built as a generic Actor Framework and contains no trading or markets specific logic.

![BusRules Actor Segregation Diagram](docs/wiki/images/BusRulesActorSegregation.gif)

The image above describes a way a high performance actor (Rule) can asynchronously request data that would ultimately creating a blocking pause to retrieve.

### Dedicated Threads, Blocking I/O and the Thread Pool
By putting a message pump in front of your threads it allows you to target asynchronous work in an orderly fashion.  What does that mean?  When you dispatch work to a thread pool there is no gaurantee which of any threads two asynchronous tasks will run on and which will start or finish first.  For instance say you perform your database updates asynchronously and you dispatch both an e-commerce order to insert and then cancel an order within a short period asynchronously via thread-pool thread.  It is possible that the cancel action might run before the insert ever was.  There a many ways of handling this race condition, but the best solution is to avoid it all together.  By making all your worker threads targetable you effectively serialize the order of actions sent to it completely avoiding a race condition scenario.

Since each queue is consumed by a dedicated thread any synchronous blocking I/O will put that thread to sleep while it waits for the result of the request.  For this reason Fortitude BusRules has created categorizes to help you partition Rules onto queues that should not call blocking I/O and those where it is acceptable to block and wait for results.  The following is a list of queue categorizes and the intended partition and purpose of each category.  The number of queues in each category is controlled via startup config.

Category
1.  Event   - high throughput, large number of events, no I/O
2.  Worker  - can perform I/O and may block
3.  Custom  - application specific segregation of I/O seperate to worker and data access layer. 
4.  NetworkInbound - socket listening decoding and publishing to other queues. 
5.  NetworkOutbound - socket publishing serializes and writes data to sockets
6.  DataAccess - segregating data access I/O from worker queue I/O and control the number of simulatanoues data access calls.

There is nothing stopping you from calling blocking I/O on any particular queue so it is up to you the programmer to keep the purpose of each queue type clear as to what it should or should not do regarding blocking that particular thread.  Segregation of Rules onto different queue types is just a helpful way to ensure some queues are read very frequently while others are allowed and expected to have long pauses between reading messages.

Note:  the optiminal number of queues to prevent thread context switching would the number of available cores minus one (for the logging thread).  Since queues are segregated between high throughput and I/O tolerating the only queue types that really need dedicated cores would be the Network(Inboudn/Outbound) and Event queue types the other queues could mostly share cores without too much effect until your message queue exceeds capacity.  In reality with hyper threading enabled you can probably double that without too much affect and if you are happy to have your worker, data access and custom queues share cores you can increase the number of dedicated Event and Network Queues.

Although there are no current dates to implement an ASP.NET core queue if there is sufficient demand for such a feature then a timeline to allow ASP.NET requests to be serviced via Fortitude BusRules.  The idea behind this would be to allow web-sockets to stream data from BusRules using the supported timer and or received events.  

If your application spins up dedicated threads and dispatches work to the thread pool you should at least consider using an Actor Framework to give you finer grained control over the number of asynchronous work items and communicating results back to the dispatching class.

## How is Fortitude BusRules different to other Actor Frameworks
To achieve zero garbage messaging and high speed transfer of messages between threads Foritutde BusRules uses a modified form of the LMAX disruption ring techniques to pre-allocate a ring of messages for each queue and have minimal cache line thrashing when adding and retireving queued messages.  The pre-allocated message queue then allows enqueueing threads to grab a slot in the queue populate the message object with a payload container and set sender and response information before it can then publish the slot as available for the consuming thread of that queue to read it as an enqueued message.  Unlike other Actor Frameworks Fortitude BusRules can support struct Payloads and can detect objects that are clonable or recyclable and perform automatic duplicating of payloads without the requirement of serializing and deserializing payloads between queues drastically improving transfer speeds between queues.  The cost of this improvement comes with the burden of knowning that if your object does not support cloning or recycling that you are potentially sharing mutable state between two threads.

The trade off to achieve zero locking transfer is that you must pre-allocate message instances to a size larger than the maximum number of outstanding asynchronous events on that queue.  If you do NOT create a queue size large enough then the message queue will stop responding while it waits for the oldest uncompleted ValueTask to complete and in most cases the asynchronous events require the message queue to process an event to complete an existing event.
This also brings the burden that all your ValueTasks must either Fail or complete before you reach your queue limit.  In practice most asynchronous workflows don't require more than 5k messages in between the initial asynchronous job and completing the job, but it depends on how many intervening messages you need to processing between start and finish.  A safe bet is to set your Event queue sizes to at least 10k slots each.

Something that will be added in a future release is a watchdog thread that monitors queue processing and alerts via logs and the console that a queue has stopped processing.  If you do see this try increasing queue allocation sizes to see if this allows outstanding asynchronous events to complete and freeing previous outstanding asynchronous awaits.

To achieve zero garabage messaging between queues Fortitude BusRules is aware of Fortitude Common Clonable, RecyclableObject.  This allows the framework to detect payloads of these types and automatically clone these objects from a pooled collection and recycle them if the object reference counter reaches zero.  This means that if you need to send an object to another actor/Rule and you intend to keep the state of the message for later use you need to either copy the information from the payload into a local state or increment the reference count to ensure the payload is not recycled at the end of processing that message.  This same technique is effectively what happens with struct Payload containers on every message.

Some actor frameworks hide the concept of queues and threads from the application developer as part of implementation details.  Fortitude BusRules allows Rule (Actor) developers to target the same or different queues when deploying new Rules into a Message Pump to give the developer control over whether a Rule should be Synchronous or Asynchronous to it's parent (Deploying) Rule.  It also allows developers to target specific Rules, Queues or QueueTypes when broadcasting or performing a request response request over the message bus. 


## What is planned for Future Releases
The following is a list in order of planned future additions to BusRules

1. Allowing BusRules to define startup services that initate startup code would allow bus rules to be bootstrapped via configuration. 
2. Rule Queue transfer is another planned feature.  To allow Queues that are overloaded to identify under-utilised queues and transfer Rules to these queues to better balance queue workloads.
3. As mentioned above there are plans to allow Fortitude BusRules to integrate with ASP.NET Core webserver to allow it to send and receive web socket streams to a browser.  
4. Another intendended feature is to allow Fortitude BusRules to connect to other instances and form a cluster where Rule listening addresses can be universally targeted on all cluster instances and Rules can be transfer across application and computer boundaries to spread out work in a horizontal fashion.




