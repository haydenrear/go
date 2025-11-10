# Purpose

The purpose of this service is to read from a Kafka topic and persist to a postgres database. It will be reading JSON records from the Kafka topic and then doing the following:

If the record is an update record, then it creates the update statement and runs it, but fails if the item is not in the database already. 
If the record is the create record then it will check if it exists already and if it exists already ignore, but otherwise input. 