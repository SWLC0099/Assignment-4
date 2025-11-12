# Setup
## 1. Clone repository
```bash 
git clone https://github.com/SWLC0099/assignment-4.git
cd assignment4
```
## 2. Install dependencies
```bash
go mod tidy
```

## 3. Running the nodes
In three separate terminals, the following:
Node 1
```bash
 go run . -id node1 -port 50051 -peers peers.json
 ```
Node 2
```bash
go run . -id node2 -port 50052 -peers peers.json
```
Node 3
```bash
go run . -id node3 -port 50053 -peers peers.json
```