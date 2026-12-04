
Activation Command
------------------

The tool supports the ``activate_fw`` command from v2.0.3 and later, and a variety of activation operations are supported.

.. note::
    Firmware activation commands do not wait for the BMC to come back online, and return immediately after issuing the command.

Here is an example of the command:

.. code-block::

    $ nvfwupd -t ip=<BMC-IP> user=**** password=**** servertype=<> activate_fw –c <Supported Command from table below>

:ref:`The supported commands table <supported-commands>` provides information about the supported commands and what they do.

.. _supported-commands:

..  table:: Supported Activation Commands Per Platform
    :name: activation_table
    :widths: auto

    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | **Supported Command**     | **Operation**                       | **Supported platform**                                  |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | PWR_STATUS                | IPMI Tool check chassis power status| MGX, GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72  |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | PWR_OFF                   | IPMI Tool chassis power off         | MGX, GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72  |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | PWR_ON                    | IPMI Tool chassis power on          | MGX, GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72  |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | PWR_CYCLE                 | IPMI Tool chassis power cycle       | MGX, GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72  |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RESET_COLD                | IPMI Tool cold reset                | MGX, GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72  |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RESET_WARM                | IPMI Tool warm reset                | MGX, GH200                                              |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | NVUE_PWR_CYCLE            | Power cycle GB200 NVL Switch NVOS   | GB200Switch, GB300Switch, and Vera Rubin NVL72 Switch   |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RF_AUX_PWR_CYCLE          | AC Cycle the BMC using Redfish      | GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72       |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RF_PWR_ON                 | Redfish chassis power on            | GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72       |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RF_PWR_OFF                | Redfish chassis power off           | GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72       |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RF_PWR_CYCLE              | Redfish chassis power cycle         | GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72       |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RF_PWR_STATUS             | Redfish chassis power status query  | GH200, GB200 NVL, GB300 NVL, and Vera Rubin NVL72       |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RF_PWRSHELF_RESET         | Redfish PowerShelf graceful restart | Delta, LiteOn, Flex, and Megmeet PowerShelves           |
    +---------------------------+-------------------------------------+---------------------------------------------------------+
    | RF_PWRSHELF_RESET_FORCE   | Redfish PowerShelf force restart    | Delta, LiteOn, Flex, and Megmeet PowerShelves           |
    +---------------------------+-------------------------------------+---------------------------------------------------------+

Library reset recovery
~~~~~~~~~~~~~~~~~~~~~~

Library callers can opt into reset recovery with ``WorkflowContext::with_compute_reset``
and the existing ``ActivationMode::SingleCommand(ActivationCommand::PowerCycle)`` request.
``ComputeResetResource`` identifies a ComputerSystem or Manager resource, and the typed
``ResetType`` selects the standard Redfish ``PowerCycle`` or ``ForceRestart`` payload.
This opt-in does not change existing library callers or CLI commands.

The caller must configure ``system_state_path`` for the resource being reset. The action
comes from ``system_reset_path`` when configured, otherwise from that resource's advertised
reset action. ``with_compute_reset`` replaces the context's paths with the supplied set;
omitted paths do not inherit endpoints from another resource. When the resource advertises
its reset action, a configured ``system_reset_path`` must resolve to the same URI.
A conflicting override is rejected before reset submission.

The reset workflow does not follow HTTP redirects. A redirected reset is rejected before
Task processing, and a redirected read, Task poll, or readiness probe is not followed.
If a BMC redirects its readiness path, set ``bmc_ready_path`` to the final URL, such as
``/redfish/v1/``.
Shared BMC clients also reject HTTPS-to-HTTP redirects; explicitly enabled HTTP fallback
remains supported.
The workflow submits the reset once, then requires successful Task or Task Monitor completion.
A Task must report ``TaskState: Completed``. ``TaskStatus`` is optional; when present,
it must be ``OK``.
Explicit failure states, failure MessageIds, and unhealthy task messages remain failures.
The response body's nonempty ``@odata.id`` takes precedence over ``Location`` only when
the body identifies a Task: its ``@odata.type`` names Task, or it provides ``TaskState``
when the type is omitted. Other resource references do not hide the header fallback.
The same identity check applies to task polling. Task URIs are not assumed to follow
a particular layout. For a ``Location`` fallback, HTTP 202 remains pending without requiring
a JSON body. HTTP 204 confirms monitor completion; HTTP 200 must contain a successful
Task document or an explicit Redfish ``Success`` response without unhealthy messages.
An unrelated resource body cannot establish completion. A Task URI selected from the
response body retains the Task-document requirement; HTTP 204 there returns
``InvalidResponse`` with completion unverified. Completed monitors are not polled again.
A fresh resource read must then succeed. ComputerSystem recovery also requires
``PowerState: On``; Manager recovery also checks ``bmc_ready_path`` when configured.
Resource availability alone is insufficient. A task that disappears is retried within
the polling budget and cannot establish success. An unconfirmed reset submission retains
its transport error, with context that acceptance is unconfirmed. An accepted request without
a usable task reference returns ``InvalidResponse``; exhausted recovery returns ``Timeout``.
These errors instruct the operator to verify target state before retrying. They do not
establish a device-reported reset failure or activation success. Explicit task failures
retain their failure classification.
The result reports task completion and resource readiness, without claiming an
independently observed reboot. These checks do not verify OS boot or running firmware versions.

``with_compute_timing`` controls recovery attempts, probe intervals, and request deadlines.
``request_timeout`` bounds the reset POST; ``recovery_probe_timeout`` bounds read-only probes.
RMS profiles configure these through ``driver.timing.transport.request_timeout`` and
``driver.timing.recovery.probe_timeout``. Host recovery uses the power-on timing; Manager
recovery uses the BMC recovery timing. Task polling and resource recovery share the selected
resource's attempt count. Pending responses consume an attempt. Task or monitor completion
immediately proceeds to recovery checks in the same attempt, including the final attempt.
After completion, remaining attempts check resource readiness only. A zero count is rejected
before reset submission.
``with_compute_reset_stabilization`` adds an optional delay before probing without consuming
attempts. The ``seconds`` field of a recovery ``Timeout`` measures elapsed polling time,
including probe intervals and requests; it excludes the reset POST and stabilization delay.
Cancellation stops discovery or recovery. Once submission begins, its response is
awaited, and cancellation or recovery failure never causes another reset submission.
