# Agent Sandbox schema fixture

`extensions.agents.x-k8s.io_sandboxtemplates.yaml` is the unmodified
SandboxTemplate structural schema from Kubernetes Agent Sandbox v1.0.11, pinned
to the upstream release. The original Apache
2.0 license is retained in `LICENSE`.

The catalog API-server tests install this schema so durable policy admission
uses actual upstream field pruning/defaulting. The full Kind journey separately
installs the checksum-pinned v1.0.11 release bundle and its real controllers;
this schema fixture alone does not verify compute behavior.

Source:
https://github.com/kubernetes-sigs/agent-sandbox/releases/tag/v1.0.11
