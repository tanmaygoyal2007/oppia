# coding: utf-8
#
# Copyright 2027 The Oppia Authors. All Rights Reserved.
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

"""Audit and migration jobs for legacy role ID string values."""

from __future__ import annotations

from core.jobs import base_jobs, job_utils
from core.jobs.io import ndb_io
from core.jobs.transforms import job_result_transforms
from core.jobs.types import job_run_result
from core.platform import models

import apache_beam as beam
from typing import Dict, Final, Tuple

MYPY = False
if MYPY:  # pragma: no cover
    from mypy_imports import user_models

(user_models,) = models.Registry.import_models([models.Names.USER])


class ChangeUserRolesValueJob(base_jobs.JobBase):
    """Updates legacy role ID strings in UserSettingsModel to match the
    corresponding role ID constant names.
    """

    DATASTORE_UPDATES_ALLOWED = True
    ROLE_VALUE_MAPPING: Final[Dict[str, str]] = {
        'ADMIN': 'CURRICULUM_ADMIN',
        'EXPLORATION_EDITOR': 'FULL_USER',
        'LEARNER': 'MOBILE_LEARNER',
    }

    def _update_role_value(self, role: str) -> str:
        """Returns the new string value for a legacy role.

        Args:
            role: str. The role string stored in the datastore.

        Returns:
            str. The updated role string.
        """
        return self.ROLE_VALUE_MAPPING.get(role, role)

    def _update_user_roles(
        self, user_model: user_models.UserSettingsModel
    ) -> Tuple[user_models.UserSettingsModel, bool]:
        """Updates the role values of a UserSettingsModel.

        Args:
            user_model: UserSettingsModel. The user settings model to update.

        Returns:
            tuple(UserSettingsModel, bool). The updated model and whether any
            role value changed.
        """
        updated_roles = [
            self._update_role_value(role) for role in user_model.roles
        ]
        updated_role = self._update_role_value(user_model.role)
        if (
            updated_roles == user_model.roles
            and updated_role == user_model.role
        ):
            return (user_model, False)
        updated_user_model = job_utils.clone_model(
            user_model, roles=updated_roles, role=updated_role
        )
        return (updated_user_model, True)

    def run(self) -> beam.PCollection[job_run_result.JobRunResult]:
        """Runs the job to update legacy role values.

        Returns:
            PCollection. The number of user models whose role values changed.
        """
        users_with_update_status = (
            self.pipeline
            | 'Get all UserSettingsModels'
            >> ndb_io.GetModels(
                user_models.UserSettingsModel.get_all(include_deleted=True)
            )
            | 'Update legacy role values' >> beam.Map(self._update_user_roles)
        )
        updated_users = (
            users_with_update_status
            | 'Select updated user models'
            >> beam.Filter(lambda result: result[1])
            | 'Extract updated user models'
            >> beam.Map(lambda result: result[0])
        )
        if self.DATASTORE_UPDATES_ALLOWED:
            unused_put_results = (
                updated_users
                | 'Save updated user models to Datastore' >> ndb_io.PutModels()
            )
        count_updated_users = (
            updated_users
            | 'Count updated user models'
            >> job_result_transforms.CountObjectsToJobRunResult(
                'USER MODELS UPDATED'
            )
        )
        return count_updated_users


class AuditChangeUserRolesValueJob(ChangeUserRolesValueJob):
    """Reports the user models that would be updated without saving them."""

    DATASTORE_UPDATES_ALLOWED = False
