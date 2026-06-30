# tunny

A tiny TCP tunneling tool

## Usage

Start TCP tunnel host

```bash
./tunny -server
```

Start tunneling:

```bash
./tunny -client -tunnel-host myserver.com -tunnel-port 8888 -url localhost:4173
```
