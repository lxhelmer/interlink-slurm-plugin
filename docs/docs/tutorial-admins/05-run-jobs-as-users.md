---
sidebar_position: 5
---

# Running each pod's job as its own user

With `RunJobsAsPodUser` on, the plugin submits every pod's Slurm job as a Linux user
known to the Slurm cluster, not as the account the plugin runs as. Slurm accounting, file ownership and filesystem permissions are then
those of that user.

:::caution Work in progress
This feature is being built in steps. Checking the user (the configuration, the
annotation and the `MinUID` check) is done. Writing the job files, calling `sbatch`,
`squeue` and `scancel`, and reading status and logs as the user are being added now,
so this page describes how they are meant to work. Multi-pod jobs (gang scheduling)
are not covered yet: see [Not covered yet](#not-covered-yet).
:::

## Turning it on

In `SlurmConfig.yaml`:

```yaml
RunJobsAsPodUser: true   # default false
MinUID: 1000             # optional, default 1000
```

| Key | Meaning |
|-----|---------|
| `RunJobsAsPodUser` | `true` runs each pod's job as the user its `slurm-job.vk.io/user` annotation names. Default `false`: nothing changes. |
| `MinUID` | The lowest UID a pod's user may have. A user with a lower UID (system and service accounts) is refused. Default `1000`. Must not be negative. |

## Naming the user of a pod

Each pod names its user with an annotation that holds a **user name**:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: my-job
  annotations:
    slurm-job.vk.io/user: "alice"
```

The plugin checks every pod before it writes anything for it:

| The pod | What happens |
|---------|--------------|
| Has no `slurm-job.vk.io/user` annotation, or it is empty | Refused (HTTP 400) |
| The annotation is not a user name, for example a number such as `"1234"` | Refused (HTTP 400). Only names are accepted, never UIDs. |
| No such user exists | Refused (HTTP 400) |
| The user's UID is below `MinUID` | Refused (HTTP 400) |
| The lookup itself fails (for example the user directory does not answer) | HTTP 500, so the pod can be retried |

When the switch is on, the annotation is the only thing that decides the user.
`spec.securityContext.runAsUser`, a flavor's `UID` and `DefaultUID` are ignored.

### Who may set the annotation

The plugin trusts the annotation: whoever can set it can run jobs as that user. The
Kubernetes cluster must make sure a pod can only name the user it belongs to. Use an
admission policy, such as a [Kyverno](https://kyverno.io/) policy, that sets or checks
`slurm-job.vk.io/user` for every pod sent to the virtual node, and stops people from
choosing it themselves. How a namespace or a person maps to a user is a decision for
each site.

## How the user is looked up

The plugin looks the user up the same way the login node does:

- `getent passwd <name>` gives the UID, the primary group and the home directory.
- `id -G <name>` gives every group the user belongs to.

Both go through the node's name service (NSS), so users and groups are found wherever
the node gets them from: local files or a directory service such as LDAP. Check on
the login node that both commands answer for a real user before you turn the switch on:

```bash
getent passwd alice
id -G alice
```

The job runs with the user's UID, primary group and all of these groups.

## Setting up the login node

The plugin runs on the Slurm login node and calls `sbatch`, `squeue` and `scancel`
there.

1. **Run the plugin as a non-root service user**, for example `interlink`. It must
   not be root.
2. **Give the plugin binary the right to change user**, and nothing more:

   ```bash
   sudo setcap cap_setuid,cap_setgid+ep /usr/local/bin/interlink-batch-sd
   getcap /usr/local/bin/interlink-batch-sd
   ```

   With these two capabilities the plugin can start a command as another user and
   group. It needs no `sudo` rules and no setuid bit. Run the `setcap` command again
   every time you replace the binary, because a new file does not keep them.
3. **Keep `DataRootFolder` owned by the service user.** The plugin keeps its own
   bookkeeping there (job ID, pod UID, timing files).

The service user does not need access to the users' home directories: everything the
plugin does there, it does as the user.

## Where the job's files go

| Directory | Owned by | Contents |
|-----------|----------|----------|
| `~<user>/interlink/<namespace>-<podUID>` | the user | Job scripts, Slurm output, container logs, env files, mount data |
| `DataRootFolder/<namespace>-<podUID>` | the service user | The plugin's bookkeeping, as without this feature |

The job directory is in the user's home, as `getent passwd` reports it. The plugin
creates and writes it as the user, so the files belong to the user and the user can
read their own output.

## What runs as the user

- Creating the job directory and writing the job's files.
- `sbatch`, so Slurm records the job under the user. The plugin does not add
  `#SBATCH --uid`.
- `squeue`, to read the job's state.
- `scancel`, when the pod is deleted.
- Reading the job's status files and logs.
- Removing the job directory when the pod is deleted.

Everything in `DataRootFolder` stays with the service user.

## Not covered yet

- **Multi-pod jobs** (`GangSchedulingEnabled`, `/createPodGroup`): running all
  members of a group as the same user is the next step and is not done yet. Do not
  turn on `RunJobsAsPodUser` together with gang scheduling for now.
