Welcome to the Fortitude wiki!

# Introduction to the Fortitude Toolkit
Fortitude is an extraction of tools and frameworks built over years of working in time sensitive, highly parallel market trading environments.  It provides a suite of Low/Zero Garbage tools for you build trading algorithms, order routers, venue adapters that can talk to each other without generating lots of disposable objects on the heap that eventually needs to pause the application while it performs garbage collection.  While some of the objects here a specific to market trading applications there is no reason any highly responsive application that cares about microsecond communication servers can't be developed using the tools and examples found in this toolkit.
One of the goals of this project is to provide a comprehensive suite of unit, component and build tests to ensure that you don't need to spend time debugging this library to perform low latency high frequency messaging.

## What is it and why should I use it
There are three majour reasons to use this library.
1. Creating low garbage event and efficent messaging servers (market orders and executions for example)
2. Creating highly asyncronous code using Fortitude BusRules without locking
3. Creating market pricing publishers or subscribers that serialize and transport efficiently with minimal to no garbage
Other reasons to use the library and framework is 


## Overview of 

## Actor bus and rules Framework
.NET is a great platform for building highly parallel applications similar to Java but it lacks a few good frameworks that Java has.  One such great framework is the Eclipse Foundation's Vertx library which provides a great way to make the best use of multiple cores by creating Vertx event and worker message queues to allow you to write servers that are highly parallel without the complexity of having to manage Thread or memory synchronization logic by allowing you to load units of work into a message pump where all messages sent to code to be marshalled onto a single thread.
This works similar to the Windows message pump and how windows operations must all be done on a single thread as thread locking, blocking and synchronisation work in highly parallel systems can end up taking the bulk of your execution time.


## Market Pricing Library



