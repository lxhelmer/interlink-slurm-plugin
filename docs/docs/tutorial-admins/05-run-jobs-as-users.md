---
sidebar_position: 5
---

# Running each pod's job as its own user

With `RunJobsAsPodUser` on, the plugin submits every pod's Slurm job as a Linux user
known to the Slurm cluster, not as the account the plugin runs as. Slurm accounting,
file ownership and filesystem permissions are then those of that user.

:::warning
Multi-pod jobs do not run as their pods' user yet. The plugin refuses to start when
`RunJobsAsPodUser` and `GangSchedulingEnabled` are both on.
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

Set `SbatchPath`, `SqueuePath` and `ScancelPath` to full paths. The commands run as
the user get a clean environment: only `PATH=/usr/local/bin:/usr/bin:/bin`, `HOME`,
`USER` and `LOGNAME`, the last three set to the user's own. Nothing else of the
plugin's environment reaches them or the job.

### Turning it off

Turn the switch off only when no job submitted with it is left. The plugin then works
on every job as its own user again, and that user cannot read, cancel or remove the
jobs that ran as their pods' users.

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

The job runs with the user's UID, primary group and all of these groups. The plugin
looks the user up again for every later request on the pod (status, logs, delete), and
checks `MinUID` again, in case it was raised.

## Setting up the login node

The plugin runs on the Slurm login node and calls `sbatch`, `squeue` and `scancel`
there. It also needs `bash`, `getent`, `id` and `timeout` (from coreutils) on the node.

1. **Run the plugin as a non-root service user**, for example `interlink`. It must
   not be root.
2. **Let only the service user run the binary.** With the capabilities of the next
   step, anyone who can run the binary, with a configuration of their own, can run
   commands as any user, root included. Make it owned by root and the service user's
   group, and closed to everyone else:

   ```bash
   sudo chown root:interlink /usr/local/bin/interlink-batch-sd
   sudo chmod 0750 /usr/local/bin/interlink-batch-sd
   ```

   Do this before the next step: `chown` removes the capabilities from a file.
3. **Give the binary the right to change user**, and nothing more:

   ```bash
   sudo setcap cap_setuid,cap_setgid+ep /usr/local/bin/interlink-batch-sd
   getcap /usr/local/bin/interlink-batch-sd
   ```

   With these two capabilities the plugin can start a command as another user and
   group. It needs no `sudo` rules and no setuid bit. Every time you replace the
   binary, run steps 2 and 3 again: a new file has neither the owner nor the
   capabilities.
4. **Keep `DataRootFolder` owned by the service user.** The plugin keeps its own
   bookkeeping there: job ID, pod UID, the pod's user name, and the job's start and
   finish times.

The service user does not need access to the users' home directories: everything the
plugin does there, it does as the user.

## Where the job's files go

| Directory | Owned by | Contents |
|-----------|----------|----------|
| `~<user>/interlink/<namespace>-<podUID>` | the user, mode 0700 | Job scripts, Slurm output, container logs, env files, mount data |
| `DataRootFolder/<namespace>-<podUID>` | the service user | The plugin's bookkeeping |

The job directory is in the user's home, as `getent passwd` reports it, so the home
must be on a filesystem the compute nodes share. The plugin creates and writes it as
the user, so the files belong to the user and the user can read their own output. Only
the user can enter it, because the env files hold the pod's secrets.

The `slurm-job.vk.io/job-workdir` annotation is ignored when the switch is on.
`slurm-job.vk.io/no-clean-workdir: "true"` still keeps the job directory when the pod
is deleted.

## What runs as the user

- Creating the job directory and writing the job's files.
- `sbatch`, so Slurm records the job under the user. The plugin adds no
  `#SBATCH --uid`, and ignores `--uid` and `--gid` in the `slurm-job.vk.io/flags`
  annotation.
- `squeue`, to read the job's state.
- `scancel`, when the pod is deleted.
- Reading the job's status files and logs, and writing its exit code file.
- Removing the job directory when the pod is deleted.

The plugin runs these through short `bash` helpers started as the user. A helper that
reads is stopped after 30 seconds and one that writes after 2 minutes, for example
when a network filesystem hangs. Everything in `DataRootFolder` stays with the service
user.
