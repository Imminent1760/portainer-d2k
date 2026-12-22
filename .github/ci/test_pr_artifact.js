'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { matchPR, matchArtifact } = require('./pr-artifact.js');

function fixtures() {
  const sha = 'a'.repeat(40);
  const run = {
    id: 10, repository: { id: 20 }, workflow_id: 30,
    event: 'pull_request', status: 'completed', conclusion: 'success',
    head_repository: { id: 40 }, head_branch: 'feature', head_sha: sha,
  };
  const pr = {
    number: 7, state: 'open', base: { ref: 'develop', repo: { id: 20 } },
    head: { ref: 'feature', repo: { id: 40 }, sha },
  };
  const artifact = {
    id: 50, name: 'pr-image', expired: false, size_in_bytes: 100,
    digest: 'sha256:' + 'b'.repeat(64),
    workflow_run: { id: 10, repository_id: 20, head_repository_id: 40,
      head_branch: 'feature', head_sha: sha },
  };
  return { run, pr, artifact };
}

test('current PR and exact artifact', () => {
  const { run, pr, artifact } = fixtures();
  assert.equal(matchPR(run, 30, 20, [pr]).number, 7);
  assert.equal(matchArtifact(run, 20, [artifact]).id, 50);
});

test('reject wrong workflow, run status, repository, stale or ambiguous PR', () => {
  const { run, pr } = fixtures();
  assert.throws(() => matchPR(run, 31, 20, [pr]));
  assert.throws(() => matchPR(run, 30, 21, [pr]));
  assert.throws(() => matchPR({ ...run, event: 'push' }, 30, 20, [pr]));
  assert.throws(() => matchPR({ ...run, status: 'in_progress' }, 30, 20, [pr]));
  assert.throws(() => matchPR({ ...run, conclusion: 'failure' }, 30, 20, [pr]));
  assert.throws(() => matchPR(run, 30, 20, []));
  assert.throws(() => matchPR(run, 30, 20, [pr, pr]));
  for (const head of [
    { ...pr.head, sha: 'c'.repeat(40) },
    { ...pr.head, repo: { id: 41 } },
    { ...pr.head, ref: 'other' },
  ]) {
    assert.throws(() => matchPR(run, 30, 20, [{ ...pr, head }]));
  }
  assert.throws(() => matchPR(run, 30, 20, [{ ...pr, state: 'closed' }]));
});

test('reject absent, duplicate, oversized, expired and unrelated artifacts', () => {
  const { run, artifact } = fixtures();
  assert.throws(() => matchArtifact(run, 20, []));
  assert.throws(() => matchArtifact(run, 20, [artifact, artifact]));
  for (const change of [
    { expired: true }, { size_in_bytes: 0 }, { size_in_bytes: 2 ** 31 },
    { digest: 'invalid' }, { id: '50' },
    { workflow_run: { ...artifact.workflow_run, id: 11 } },
    { workflow_run: { ...artifact.workflow_run, repository_id: 21 } },
    { workflow_run: { ...artifact.workflow_run, head_repository_id: 41 } },
    { workflow_run: { ...artifact.workflow_run, head_sha: 'c'.repeat(40) } },
  ]) {
    assert.throws(() => matchArtifact(run, 20, [{ ...artifact, ...change }]));
  }
});
