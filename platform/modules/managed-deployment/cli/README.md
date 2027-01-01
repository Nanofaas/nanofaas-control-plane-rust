# Managed deployment commands

Select one of `container-deployment-provider`, `containerd-deployment-provider`
or `k8s-deployment-provider` in the control-plane recipe. The CLI built from
that recipe includes the same operations for all three providers.

```sh
nanofaas fn replicas get echo
nanofaas fn replicas set echo 2
nanofaas fn resources get echo
nanofaas fn resources set echo --cpu 1.5 --memory 512
```

With no provider selected these commands are absent. The server still supports
functions registered with an external endpoint.
