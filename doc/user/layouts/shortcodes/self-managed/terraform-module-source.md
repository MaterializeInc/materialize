{{- $module := .Get 0 -}}
{{- $name := path.Base $module -}}
In your own Terraform code, reference each module by its GitHub URL rather than cloning or forking the repository. For example:

```hcl
module "{{ $name }}" {
  source = "github.com/MaterializeInc/materialize-terraform-self-managed//{{ $module }}?ref=<RELEASE_TAG>"
  # ... your configuration ...
}
```

- The double slash (`//`) separates the repository from the path to the module.
- Replace `<RELEASE_TAG>` with a [release tag](https://github.com/MaterializeInc/materialize-terraform-self-managed/tags). Use the same tag for all Materialize-provided modules.
- `ref` pins the modules, not the Terraform providers. To pin provider versions, commit the `.terraform.lock.hcl` file from your root module.

The examples in the repository use relative paths (such as `../../modules/{{ $name }}`), which only work inside the repository. If you copy an example into your own code, replace each relative path with the module's GitHub URL.
