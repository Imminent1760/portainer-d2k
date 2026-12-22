'use strict';

// Only GitHub API metadata is authoritative; the archive supplies no identity.
const MAX_ZIP = (1 << 30) + (1 << 20);
const positiveID = value => Number.isSafeInteger(value) && value > 0;

function matchPR(run, workflowId, repositoryId, pulls) {
  if (!positiveID(run.id) || !positiveID(workflowId) ||
      !positiveID(repositoryId) || run.repository?.id !== repositoryId ||
      run.workflow_id !== workflowId || run.event !== 'pull_request' ||
      run.status !== 'completed' || run.conclusion !== 'success' ||
      !positiveID(run.head_repository?.id) ||
      typeof run.head_branch !== 'string' || !run.head_branch ||
      !/^[0-9a-f]{40}$/.test(run.head_sha ?? '')) {
    throw new Error('Unexpected workflow run identity');
  }
  const matches = pulls.filter(p =>
    p.state === 'open' && p.base?.ref === 'develop' &&
    p.base.repo?.id === repositoryId &&
    p.head?.repo?.id === run.head_repository.id &&
    p.head.ref === run.head_branch && p.head.sha === run.head_sha);
  if (matches.length !== 1 || !positiveID(matches[0].number)) {
    throw new Error('Run does not identify one current open PR');
  }
  return matches[0];
}

function matchArtifact(run, repositoryId, artifacts) {
  const matches = artifacts.filter(a => a.name === 'pr-image');
  if (matches.length !== 1) throw new Error('Missing or ambiguous PR artifact');
  const a = matches[0];
  const w = a.workflow_run;
  if (!positiveID(a.id) || a.expired !== false ||
      !Number.isSafeInteger(a.size_in_bytes) || a.size_in_bytes < 1 || a.size_in_bytes > MAX_ZIP ||
      !/^sha256:[0-9a-f]{64}$/.test(a.digest ?? '') ||
      w?.id !== run.id || w.repository_id !== repositoryId ||
      w.head_repository_id !== run.head_repository.id ||
      w.head_branch !== run.head_branch || w.head_sha !== run.head_sha) {
    throw new Error('Unexpected artifact identity, digest or size');
  }
  return a;
}

module.exports = { matchPR, matchArtifact };
