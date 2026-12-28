# Networking

Tasks do not get a Kubernetes Service or Ingress of their own. Every request to a task goes through Agent Substrate's **atenet router**, the `atenet-router` Service in the `ate-system` namespace. The router reads a single header, `ate-target-actor`, resolves the actor to the worker it is running on, resumes it first if it was suspended, and proxies the request there. `Host` and `:authority` are left alone for your application; the header alone selects the target.

The header value is `<atespace>/<task>`. AX always names a task's actor after the task, so `default/task123` reaches the task `task123` in the `default` atespace.

## From inside the cluster

Plain HTTPS requests to port 443 on `atenet-router` are delivered to port 80 inside the task container, where your workload can serve its own HTTP or gRPC API. Use the Service DNS name and add the `ate-target-actor` header (with your pod's mTLS client certificate):

```bash
curl -H "ate-target-actor: default/task123" \
  https://atenet-router.ate-system.svc.cluster.local/
```

To reach a port other than 80 (such as `ax-runner`'s internal port 8098), open an HTTP `CONNECT` tunnel through the router's CONNECT-TLS listener on port 8444 with `ate-target-actor` on the outer `CONNECT` request.

## From your machine

Use `kubectl ate proxy actor` (or port-forward `svc/atenet-router` port 443 for port 80, or port 8444 for CONNECT tunneling):

```bash
kubectl ate proxy actor task123 8001:80 -a default
curl http://localhost:8001/
```

## gRPC request routing

Send the header as outgoing metadata under the lowercase key when calling a workload gRPC service on port 80 through port 443:

```go
ctx = metadata.AppendToOutgoingContext(ctx, "ate-target-actor", "default/task123")
resp, err := client.SomeMethod(ctx, req)
```

`ax ssh` reaches the runner's guest gRPC services on port 8098 by tunneling `h2c` over `CONNECT` on port 8444.
