# BlockchainIST

Distributed Systems Project 2026

**Group T14**

*(choose one of the following levels and erase the other one)*  
**Difficulty level: I am Death incarnate!**


### Code Identification

In all source files (namely in the *groupId*s of the POMs), replace __GXX__ with your group identifier. The group
identifier consists of either A or T followed by the group number - always two digits. This change is important for 
code dependency management, to ensure your code runs using the correct components and not someone else's.

### Team Members


| Number | Name              | User                                  | Email                               |
|--------|-------------------|---------------------------------------|-------------------------------------|
| 102993 | Diogo Tomé        | <https://github.com/diogotome3>       | <diogo.tome@tecnico.ulisboa.pt>     |
| 109300 | Samuel Bernardes  | <https://github.com/samukab7>         |<samuel.bernardes@tecnico.ulisboa.pt>|
|  99070 | Francisco Silva   | <https://github.com/franciscombsilva> | <francisco.silva@tecnico.ulisboa.pt>|

## Getting Started

The overall system is made up of several modules.
The definition of messages and services is in _Contract_.

See the [Project Statement](https://github.com/tecnico-distsys/BlockchainIST-2026) for a complete domain and system description.

### Prerequisites

The Project is configured with Java 17 (which is only compatible with Maven >= 3.8), but if you want to use Java 11 you
can too -- just downgrade the version in the POMs.

To confirm that you have them installed and which versions they are, run in the terminal:

```s
javac -version
mvn -version
```

### Installation

To compile and install all modules:

```s
mvn clean install
```

## Built With

* [Maven](https://maven.apache.org/) - Build and dependency management tool;
* [gRPC](https://grpc.io/) - RPC framework.
