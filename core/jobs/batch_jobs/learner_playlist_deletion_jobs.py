# coding: utf-8
#
# Copyright 2026 The Oppia Authors. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS-IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Jobs for deleting LearnerPlaylistModel data."""

from __future__ import annotations

from core.jobs import base_jobs
from core.jobs.io import ndb_io
from core.jobs.transforms import job_result_transforms
from core.jobs.types import job_run_result
from core.platform import models

import apache_beam as beam

MYPY = False
if MYPY:  # pragma: no cover
    from mypy_imports import user_models

(user_models,) = models.Registry.import_models([models.Names.USER])


class DeleteLearnerPlaylistModelsJob(base_jobs.JobBase):
    """Job that deletes LearnerPlaylistModel entities."""

    def run(self) -> beam.PCollection[job_run_result.JobRunResult]:
        """Deletes LearnerPlaylistModel entities from the datastore.

        Returns:
            PCollection. A PCollection containing the count of deleted models.
        """
        learner_playlist_models = (
            self.pipeline
            | 'Get all LearnerPlaylistModels'
            >> ndb_io.GetModels(
                user_models.LearnerPlaylistModel.get_all(include_deleted=True)
            )
        )

        unused_delete_result = (
            learner_playlist_models
            | 'Extract keys' >> beam.Map(lambda model: model.key)
            | 'Delete all models' >> ndb_io.DeleteModels()
        )

        return (
            learner_playlist_models
            | 'Count deleted models'
            >> job_result_transforms.CountObjectsToJobRunResult(
                'LEARNER PLAYLIST MODELS DELETED'
            )
        )
