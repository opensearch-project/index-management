/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.indexmanagement.indexstatemanagement.transport.action.executemanagedindex

enum class ExecuteNowResult {
    /** The job ran. The run may still have been a no-op, for example when the cluster is red or the step is backing off. */
    EXECUTED,

    /** A scheduled or another on demand run holds the job lock. */
    ALREADY_RUNNING,

    /** Execution is paused while nodes with an older ISM version are still in the cluster. */
    UPGRADE_IN_PROGRESS,

    /** The job is disabled, for example because the policy has completed or failed, ISM is disabled or the policy did not validate. Nothing was run. */
    JOB_DISABLED,
}
