---
title: "VS Code extension"
description: "Use the Materialize mz-deploy extension for VS Code."
menu:
  main:
    parent: developer-tools
    weight: 55
    identifier: "vs-code"
    name: "VS Code extension"
---

The [Materialize mz-deploy extension](https://marketplace.visualstudio.com/items?itemName=MaterializeInc.mz-deploy)
adds SQL language support for [mz-deploy](/developer-tools/mz-deploy/)
projects to VS Code: go-to-definition, hover, completions, parse error
diagnostics, and code lenses for running unit tests and explaining objects.

## Install the extension

Search for **mz-deploy** in the VS Code Extensions view, or install it from the
command line:

```shell
code --install-extension MaterializeInc.mz-deploy
```

The extension runs the `mz-deploy` language server, so `mz-deploy` must be
installed. See [Get started with mz-deploy](/developer-tools/mz-deploy/get-started/).
The extension activates when your workspace contains a `project.toml`.

For the extension settings, and for setting up other editors, see
[Editor setup](/developer-tools/mz-deploy/editor-setup/).
