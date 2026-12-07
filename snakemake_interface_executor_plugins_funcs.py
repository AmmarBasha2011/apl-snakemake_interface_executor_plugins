"""مولّد تلقائياً — مكتبة snakemake_interface_executor_plugins لـ APL.

مكتبة snakemake_interface_executor_plugins للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية snakemake_interface_executor_plugins، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_FUNCS = {
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_بيرسيستينك_بيرسيستينك_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.persistence.PersistenceExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_تسجيل_لوجير_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.logging.LoggerExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_تسجيل_لوجير_يكسيكوتور_ينتيرفاك_خطأ": "snakemake_interface_executor_plugins.logging.LoggerExecutorInterface.error",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_تسجيل_لوجير_يكسيكوتور_ينتيرفاك_ديبوج": "snakemake_interface_executor_plugins.logging.LoggerExecutorInterface.debug",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_تسجيل_لوجير_يكسيكوتور_ينتيرفاك_معلومات": "snakemake_interface_executor_plugins.logging.LoggerExecutorInterface.info",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جمّع_جوب_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.jobs.GroupJobExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_بروبيرتيس": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.properties",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_جلب_انتظار_فور_فيليس": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.get_wait_for_files",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_جلب_تارجيت_سبيك": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.get_target_spec",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_روليس": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.rules",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_ريجيستير": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.register",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_سجل_خطأ": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.log_error",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_سجل_معلومات": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.log_info",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_فورمات_ويلدكاردس": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.format_wildcards",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_لوجفيل_سوجيستيون": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.logfile_suggestion",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_هل_جمّع": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.is_group",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_سينجل_جوب_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.jobs.SingleJobExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_داج_DAG_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.dag.DAGExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_داج_DAG_يكسيكوتور_ينتيرفاك_جلب_ساورسيس": "snakemake_interface_executor_plugins.dag.DAGExecutorInterface.get_sources",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_داج_DAG_يكسيكوتور_ينتيرفاك_جلب_ونيديد_تيمب_فيليس": "snakemake_interface_executor_plugins.dag.DAGExecutorInterface.get_unneeded_temp_files",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_داج_DAG_يكسيكوتور_ينتيرفاك_ينكومبليت_يكستيرنال_جوبيد": "snakemake_interface_executor_plugins.dag.DAGExecutorInterface.incomplete_external_jobid",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_ريجيستري_بلوجين_بلوجين": "snakemake_interface_executor_plugins.registry.plugin.Plugin",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_ريجيستري_يكسيكوتور_بلوجين_ريجيستري": "snakemake_interface_executor_plugins.registry.ExecutorPluginRegistry",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_ريجيستري_يكسيكوتور_بلوجين_ريجيستري_حمّل_بلوجين": "snakemake_interface_executor_plugins.registry.ExecutorPluginRegistry.load_plugin",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_ريجيستري_يكسيكوتور_بلوجين_ريجيستري_كوليكت_بلوجينس": "snakemake_interface_executor_plugins.registry.ExecutorPluginRegistry.collect_plugins",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_ريجيستري_يكسيكوتور_بلوجين_ريجيستري_يكسبيكتيد_اتريبوتيس": "snakemake_interface_executor_plugins.registry.ExecutorPluginRegistry.expected_attributes",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_ستشيدولير_جوب_ستشيدولير_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.scheduler.JobSchedulerExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_ستشيدولير_جوب_ستشيدولير_يكسيكوتور_ينتيرفاك_يكسيكوتور_خطأ_رد_نداء": "snakemake_interface_executor_plugins.scheduler.JobSchedulerExecutorInterface.executor_error_callback",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_جمّع_سيتينجس_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.settings.GroupSettingsExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_ديبلويمينت_سيتينجس_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.settings.DeploymentSettingsExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_ديبلويمينت_ميثود": "snakemake_interface_executor_plugins.settings.DeploymentMethod",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_ريموت_يكسيكوتيون_سيتينجس_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.settings.RemoteExecutionSettingsExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_ستوراج_سيتينجس_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.settings.StorageSettingsExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_شاريد_FS_وساج": "snakemake_interface_executor_plugins.settings.SharedFSUsage",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_شاريد_FS_وساج_تشويسيس": "snakemake_interface_executor_plugins.settings.SharedFSUsage.choices",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_كومون_سيتينجس": "snakemake_interface_executor_plugins.settings.CommonSettings",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_يكسيك_نمط": "snakemake_interface_executor_plugins.settings.ExecMode",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_يكسيكوتور_سيتينجس_أساس": "snakemake_interface_executor_plugins.settings.ExecutorSettingsBase",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_سيتينجس_يكسيكوتيون_سيتينجس_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.settings.ExecutionSettingsExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_كلي_سباونيد_جوب_ارجس_فاكتوري_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.cli.SpawnedJobArgsFactoryExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_كلي_سباونيد_جوب_ارجس_فاكتوري_يكسيكوتور_ينتيرفاك_بريكوماند": "snakemake_interface_executor_plugins.cli.SpawnedJobArgsFactoryExecutorInterface.precommand",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_كلي_سباونيد_جوب_ارجس_فاكتوري_يكسيكوتور_ينتيرفاك_جينيرال_ارجس": "snakemake_interface_executor_plugins.cli.SpawnedJobArgsFactoryExecutorInterface.general_args",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_كلي_سباونيد_جوب_ارجس_فاكتوري_يكسيكوتور_ينتيرفاك_ينفارس": "snakemake_interface_executor_plugins.cli.SpawnedJobArgsFactoryExecutorInterface.envvars",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_اربط_كلي_ارجس": "snakemake_interface_executor_plugins.utils.join_cli_args",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_اسينك_قفل": "snakemake_interface_executor_plugins.utils.async_lock",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_تارجيت_سبيك": "snakemake_interface_executor_plugins.utils.TargetSpec",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_فورمات_كلي_ارج": "snakemake_interface_executor_plugins.utils.format_cli_arg",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_فورمات_كلي_بوس_ارج": "snakemake_interface_executor_plugins.utils.format_cli_pos_arg",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_فورمات_كلي_قيمة": "snakemake_interface_executor_plugins.utils.format_cli_value",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_ميب_أساس_64": "snakemake_interface_executor_plugins.utils.maybe_base64",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_هل_كوتيد": "snakemake_interface_executor_plugins.utils.is_quoted",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_ورل_كان_بارس": "snakemake_interface_executor_plugins.utils.url_can_parse",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_ينكود_اس_أساس_64": "snakemake_interface_executor_plugins.utils.encode_as_base64",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وتيلس_ينكود_تارجيت_جوبس_كلي_ارجس": "snakemake_interface_executor_plugins.utils.encode_target_jobs_cli_args",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_وركفلو_وركفلو_يكسيكوتور_ينتيرفاك": "snakemake_interface_executor_plugins.workflow.WorkflowExecutorInterface",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_سوبميتيد_جوب_معلومات": "snakemake_interface_executor_plugins.executors.base.SubmittedJobInfo",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_برينت_جوب_خطأ": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.print_job_error",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_برينتجوب": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.printjob",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_جلب_ريساورك_ديكلاراتيونس": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.get_resource_declarations",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_جلب_ريساورك_ديكلاراتيونس_قاموس": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.get_resource_declarations_dict",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_رول_بريفيكس": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.rule_prefix",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_ريبورت_جوب_خطأ": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.report_job_error",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_ريبورت_جوب_سوبميسيون": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.report_job_submission",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_ريبورت_جوب_سوكسيس": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.report_job_success",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_شغّل_جوب": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.run_job",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_شغّل_جوب_بر": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.run_job_pre",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_شغّل_جوبس": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.run_jobs",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_شوتدون": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.shutdown",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_كانسيل": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.cancel",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_هاندل_جوب_خطأ": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.handle_job_error",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_أساس_مجرد_يكسيكوتور_هاندل_جوب_سوكسيس": "snakemake_interface_executor_plugins.executors.base.AbstractExecutor.handle_job_success",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور": "snakemake_interface_executor_plugins.executors.real.RealExecutor",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_اديتيونال_جينيرال_ارجس": "snakemake_interface_executor_plugins.executors.real.RealExecutor.additional_general_args",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_جلب_بيثون_يكسيكوتابل": "snakemake_interface_executor_plugins.executors.real.RealExecutor.get_python_executable",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_جلب_جوب_ارجس": "snakemake_interface_executor_plugins.executors.real.RealExecutor.get_job_args",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_جلب_جوب_يكسيك_بريفيكس": "snakemake_interface_executor_plugins.executors.real.RealExecutor.get_job_exec_prefix",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_جلب_جوب_يكسيك_سوفيكس": "snakemake_interface_executor_plugins.executors.real.RealExecutor.get_job_exec_suffix",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_جلب_سناكيفيل": "snakemake_interface_executor_plugins.executors.real.RealExecutor.get_snakefile",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_جلب_يكسيك_نمط": "snakemake_interface_executor_plugins.executors.real.RealExecutor.get_exec_mode",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_جلب_ينفار_ديكلاراتيونس": "snakemake_interface_executor_plugins.executors.real.RealExecutor.get_envvar_declarations",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_ريبورت_جوب_سوبميسيون": "snakemake_interface_executor_plugins.executors.real.RealExecutor.report_job_submission",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_فورمات_جوب_يكسيك": "snakemake_interface_executor_plugins.executors.real.RealExecutor.format_job_exec",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_هاندل_جوب_خطأ": "snakemake_interface_executor_plugins.executors.real.RealExecutor.handle_job_error",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_هاندل_جوب_سوكسيس": "snakemake_interface_executor_plugins.executors.real.RealExecutor.handle_job_success",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريل_ريل_يكسيكوتور_ينفارس": "snakemake_interface_executor_plugins.executors.real.RealExecutor.envvars",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_اكتب_جوبسكريبت": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.write_jobscript",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_برينت_جوب_خطأ": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.print_job_error",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_تشيك_اكتيف_جوبس": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.check_active_jobs",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_جلب_بيثون_يكسيكوتابل": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.get_python_executable",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_جلب_جوب_ارجس": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.get_job_args",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_جلب_جوبسكريبت": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.get_jobscript",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_جلب_جوبنام": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.get_jobname",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_جلب_يكسيك_نمط": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.get_exec_mode",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_ريبورت_جوب_سوبميسيون": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.report_job_submission",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_شوتدون": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.shutdown",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_كانسيل": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.cancel",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_كانسيل_جوبس": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.cancel_jobs",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_نوم": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.sleep",
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_يكسيكوتورس_ريموت_ريموت_يكسيكوتور_هاندل_جوب_سوكسيس": "snakemake_interface_executor_plugins.executors.remote.RemoteExecutor.handle_job_success",
}

SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_CONSTS = {
    "سناكيماك_ينتيرفاك_يكسيكوتور_بلوجينس_جوبس_جوب_يكسيكوتور_ينتيرفاك_هيغيست_بريوريتي": "snakemake_interface_executor_plugins.jobs.JobExecutorInterface.HIGHEST_PRIORITY",
}

IMPORT_MODULES = ['snakemake_interface_executor_plugins', 'snakemake_interface_executor_plugins.cli', 'snakemake_interface_executor_plugins.dag', 'snakemake_interface_executor_plugins.executors.base', 'snakemake_interface_executor_plugins.executors.real', 'snakemake_interface_executor_plugins.executors.remote', 'snakemake_interface_executor_plugins.jobs', 'snakemake_interface_executor_plugins.logging', 'snakemake_interface_executor_plugins.persistence', 'snakemake_interface_executor_plugins.registry', 'snakemake_interface_executor_plugins.registry.plugin', 'snakemake_interface_executor_plugins.scheduler', 'snakemake_interface_executor_plugins.settings', 'snakemake_interface_executor_plugins.utils', 'snakemake_interface_executor_plugins.workflow']
IMPORT_CHECK = r"(?<![\w.])(?:snakemake_interface_executor_plugins)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_HELP = [
    "# snakemake_interface_executor_plugins - مكتبة snakemake_interface_executor_plugins للغة APL",
]

_SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _snakemake_interface_executor_plugins_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_CONSTS:
        return SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_CONSTS[word]
    if word in SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_FUNCS:
        return SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_FUNCS[word] + (open_paren or "")
    return match.group(0)


def SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _SNAKEMAKE_INTERFACE_EXECUTOR_PLUGINS_TOKEN.sub(_snakemake_interface_executor_plugins_replace, text)
