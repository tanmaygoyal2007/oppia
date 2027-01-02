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

"""Unit tests for jobs.batch_jobs.user_roles_value_change_jobs."""

from __future__ import annotations

from core.jobs import job_test_utils
from core.jobs.batch_jobs import user_roles_value_change_jobs
from core.jobs.types import job_run_result
from core.platform import models

from typing import Final, List, Type

MYPY = False
if MYPY:  # pragma: no cover
    from mypy_imports import datastore_services, user_models

datastore_services = models.Registry.import_datastore_services()
(user_models,) = models.Registry.import_models([models.Names.USER])


class MockUserSettingsModel(user_models.UserSettingsModel):
    """Mock UserSettingsModel that allows legacy role string values."""

    role = datastore_services.StringProperty(required=True, indexed=True)
    roles = datastore_services.StringProperty(repeated=True, indexed=True)


class UserRolesValueChangeJobTestsBase(job_test_utils.JobTestBase):
    """Base test class for user role value change jobs."""

    def setUp(self) -> None:
        """Sets up the mock user settings model."""
        super().setUp()
        user_model_swap = self.swap(
            user_models, 'UserSettingsModel', MockUserSettingsModel
        )
        user_model_swap.__enter__()
        self.addCleanup(user_model_swap.__exit__, None, None, None)

    def _create_and_put_user(
        self, user_id: str, role: str, roles: List[str]
    ) -> None:
        """Creates a user model with the given role values and saves it.

        Args:
            user_id: str. The ID of the user.
            role: str. The deprecated singular role value.
            roles: list(str). The list of role values.
        """
        user = self.create_model(
            user_models.UserSettingsModel,
            id=user_id,
            email='%s@example.com' % user_id,
            username=user_id,
            role=role,
            roles=roles,
        )
        user.update_timestamps()
        self.put_multi([user])


class ChangeUserRolesValueJobTests(UserRolesValueChangeJobTestsBase):
    """Tests for ChangeUserRolesValueJob."""

    JOB_CLASS: Type[user_roles_value_change_jobs.ChangeUserRolesValueJob] = (
        user_roles_value_change_jobs.ChangeUserRolesValueJob
    )

    LEGACY_ADMIN: Final = 'ADMIN'
    LEGACY_FULL_USER: Final = 'EXPLORATION_EDITOR'
    LEGACY_MOBILE_LEARNER: Final = 'LEARNER'

    def test_empty_storage(self) -> None:
        self.assert_job_output_is_empty()

    def test_legacy_role_values_are_updated(self) -> None:
        self._create_and_put_user(
            'user_1', self.LEGACY_ADMIN, [self.LEGACY_ADMIN]
        )
        self._create_and_put_user(
            'user_2',
            self.LEGACY_ADMIN,
            [self.LEGACY_ADMIN, self.LEGACY_FULL_USER],
        )
        self._create_and_put_user(
            'user_3',
            self.LEGACY_FULL_USER,
            [self.LEGACY_FULL_USER, 'MODERATOR'],
        )
        self._create_and_put_user(
            'user_4', self.LEGACY_MOBILE_LEARNER, [self.LEGACY_MOBILE_LEARNER]
        )

        self.assert_job_output_is(
            [
                job_run_result.JobRunResult(
                    stdout='USER MODELS UPDATED SUCCESS: 4'
                )
            ]
        )

        user_1 = user_models.UserSettingsModel.get_by_id('user_1')
        assert user_1 is not None
        self.assertEqual(user_1.role, 'CURRICULUM_ADMIN')
        self.assertEqual(user_1.roles, ['CURRICULUM_ADMIN'])

        user_2 = user_models.UserSettingsModel.get_by_id('user_2')
        assert user_2 is not None
        self.assertEqual(user_2.role, 'CURRICULUM_ADMIN')
        self.assertEqual(user_2.roles, ['CURRICULUM_ADMIN', 'FULL_USER'])

        user_3 = user_models.UserSettingsModel.get_by_id('user_3')
        assert user_3 is not None
        self.assertEqual(user_3.role, 'FULL_USER')
        self.assertEqual(user_3.roles, ['FULL_USER', 'MODERATOR'])

        user_4 = user_models.UserSettingsModel.get_by_id('user_4')
        assert user_4 is not None
        self.assertEqual(user_4.role, 'MOBILE_LEARNER')
        self.assertEqual(user_4.roles, ['MOBILE_LEARNER'])

    def test_up_to_date_role_values_are_unchanged(self) -> None:
        self._create_and_put_user(
            'user_1', 'CURRICULUM_ADMIN', ['CURRICULUM_ADMIN']
        )
        self._create_and_put_user(
            'user_2', 'FULL_USER', ['FULL_USER', 'MODERATOR']
        )
        self._create_and_put_user(
            'user_3', 'MOBILE_LEARNER', ['MOBILE_LEARNER']
        )

        self.assert_job_output_is_empty()

        user_1 = user_models.UserSettingsModel.get_by_id('user_1')
        assert user_1 is not None
        self.assertEqual(user_1.role, 'CURRICULUM_ADMIN')
        self.assertEqual(user_1.roles, ['CURRICULUM_ADMIN'])


class AuditChangeUserRolesValueJobTests(UserRolesValueChangeJobTestsBase):
    """Tests for AuditChangeUserRolesValueJob."""

    JOB_CLASS: Type[
        user_roles_value_change_jobs.AuditChangeUserRolesValueJob
    ] = user_roles_value_change_jobs.AuditChangeUserRolesValueJob

    def test_audit_job_does_not_update_datastore(self) -> None:
        self._create_and_put_user('user_1', 'ADMIN', ['ADMIN'])

        self.assert_job_output_is(
            [
                job_run_result.JobRunResult(
                    stdout='USER MODELS UPDATED SUCCESS: 1'
                )
            ]
        )

        user_1 = user_models.UserSettingsModel.get_by_id('user_1')
        assert user_1 is not None
        self.assertEqual(user_1.role, 'ADMIN')
        self.assertEqual(user_1.roles, ['ADMIN'])
