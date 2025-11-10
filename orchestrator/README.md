# Purpose

This service is a go service in a code indexing workflow, and it orchestrates the kubernetes cluster for the services. 

The services are

1. a services that crawls the web for sources, saves the sources to a directory, and then sends a message that the sources are available to be indexed
2. a service that takes as input source code and indexes sources files, and then sends the indexes it creates on a kafka topic
3. a service that reads from the kafka topic that the indexer writes to and then applies those index changes to the databases.
4. this service, which reads from the services that crawls the web, and orchestrates the indexer and persister.

Each source code library that the crawler crawls will have it's own postgres database, and this orchestrator is in charge of spinning up that database and then de-provisioning it once it has been indexed. The persist node can be scaled independently, and we'll assume that we have a set number of kafka brokers. The indexer node and the postgres database are scaled and deployed together, and de-provisioned together.


```puml
@startuml

component orchestrator
component crawler
component persister
component indexer

queue kafka
database postgres

orchestrator -> kafka
indexer --> kafka: index sources\nnotify indexed
kafka --> indexer
kafka --> orchestrator
persister --> kafka
persister --> kafka
persister -> postgres: save code indexes
crawler --> kafka: after crawling\nnotify sources available

@enduml
```