import os
from collections import Counter
from inspect import isgeneratorfunction
from decorator import decorator
from peewee import IntegrityError, ProgrammingError, JOIN
from sdsstools.configuration import get_config
from astra.utils import log, Timer, resolve_task, resolve_model, get_return_type, expects_source_types, expects_spectrum_types, version_string_to_integer, get_task_group_by_string

NAME = "astra"
__version__ = "1.0.0"

# Data products must be readable by other people (e.g., for the SAS and data releases). Files and
# directories otherwise take their mode from whatever umask the process inherits, and Slurm or
# Airflow jobs can inherit a restrictive one (e.g., 027), which leaves products unreadable.
os.umask(0o022)

@decorator
def task(
    function,
    *args,
    group_by=None,
    live: bool = False,
    batch_size: int = 1000,
    write_frequency: int = 300,
    write_to_database: bool = True,
    re_raise_exceptions: bool = True,
    **kwargs
):
    """
    A decorator for functions that serve as Astra tasks.

    :param function:
        The callable to decorate.

    :param *args:
        The arguments to the task.

    :param live: [optional]
        If `True` then results will be yielded as they are completed, even if not yet
        written to the database. If `False` (default) then results will be written to
        the database in batches and then yielded. Keep this `False` if you plan to do
        anything with the results. You can use `True` if you just want to know the
        task status.

    :param batch_size: [optional]
        The number of rows to insert per batch (default: 1000).

    :param write_frequency: [optional]
        The number of seconds to wait before saving the results to the database (default: 300).

    :param write_to_database: [optional]
        If `True` (default), results will be written to the database. Otherwise, they will be ignored.

    :param re_raise_exceptions: [optional]
        If `True` (default), exceptions raised in the task will be raised. Otherwise, they will be logged and ignored.

    :param **kwargs:
        Keyword arguments for the task and the task decorator. See below.
    """

    if not isgeneratorfunction(function):
        log.warning(f"Tasks should be generators that `yield` results, but {function} does not `yield`.")

    n, results = (0, [])
    with Timer(
        function(*args, **kwargs),
        frequency=write_frequency,
        attr_t_elapsed="t_elapsed",
        attr_t_overhead="t_overhead",
    ) as timer:
        while True:
            try:
                result = next(timer)

                if result is Ellipsis:
                    continue

                if not write_to_database:
                    yield result
                else:
                    results.append(result)
                    n += 1

            except StopIteration:
                break

            except:
                log.exception(f"Exception raised in task {function.__name__}")
                if re_raise_exceptions:
                    raise

            finally:
                if write_to_database and (timer.check_point or n >= batch_size):
                    with timer.pause():
                        # Add estimated overheads to each result.
                        timer.add_overheads(results)
                        try:
                            yield from bulk_insert_or_replace_pipeline_results(results)
                        except:
                            log.exception(f"Exception trying to insert results to database:")
                            if re_raise_exceptions:
                                raise
                        finally:
                            results = [] # avoid memory leak, which can happen if we are running
                            n = 0

    # It is only at this point that we know:
    # - how many results were created
    # - what the total time elapsed was
    # - what the true cost of overhead time was (before and after yielding results)
    if n > 0:
        if write_to_database:
            timer.add_overheads(results)
            yield from bulk_insert_or_replace_pipeline_results(results)
            # try:
            #     # Write any remaining results to the database.
            #     yield from bulk_insert_or_replace_pipeline_results(results)
            # except:
            #     raise
            #     log.exception(f"Exception trying to insert results to database:")
            #     if re_raise_exceptions:
            #         raise


def bulk_insert_or_replace_pipeline_results(results, avoid_integrity_exceptions=True):
    """
    Insert a batch of results to the database.

    :param results:
        A list of records to create (e.g., sub-classes of `astra.models.BaseModel`).
    """
    #log.info(f"Bulk inserting {len(results)} into the database")

    if len(results) == 0:
        return

    first = results[0]
    database, model = (first._meta.database, first.__class__)
    # Here, `preserve` is the set of fields that we want to overwrite if there is a conflict.
    # We do not want to overwrite `task_pk` or `created`, and `v_astra_major_minor` is a generated field.
    preserve = list(set(model._meta.fields.values()) - {model.task_pk, model.created, model.v_astra_major_minor})

    # Check whether we are on conflict on (spectrum_pk, v_astra) or (source_pk, v_astra).
    try:
        first_conflict_target = model.spectrum_pk
        first_conflict_target_name = "spectrum_pk"
    except AttributeError:
        first_conflict_target = model.source_pk
        first_conflict_target_name = "source_pk"

    # Some status tables (e.g. `AstraSpectrumProductStatus`) are additionally scoped by
    # `pipeline`, since one source/spectrum can have rows for many different pipelines. The
    # unique constraint (and therefore the ON CONFLICT target) must include it too, or the
    # upsert fails to match any constraint at all.
    conflict_target = [first_conflict_target, model.v_astra_major_minor]
    if hasattr(model, "pipeline"):
        conflict_target.append(model.pipeline)

    # We cannot guarantee that the order of the RETURNING clause will be the same as the input order.
    # We need the `task_pk` generated, and we need (`spectrum_pk`, `v_astra`) to map to the results list, and we need
    # `created` so that we can attach it to the object.
    # peewee's insert_many takes its column list from the keys of the first row,
    # and silently drops any column that only later rows have.  If the first
    # result is sparse (e.g., a `flag_no_result` row with only primary keys and
    # flags), every result in the batch would lose its values.  Give every row
    # the same keys; fields absent from a row were never set and have no
    # default, so they are NULL.
    columns = set().union(*(r.__data__.keys() for r in results))
    rows = [{k: r.__data__.get(k) for k in columns} for r in results]

    try:
        q = (
            model
            .insert_many(rows)
            .returning(
                model.task_pk,
                first_conflict_target,
                model.v_astra,
                model.created
            )
            .on_conflict(
                conflict_target=conflict_target,
                preserve=preserve
            )
            .tuples()
            .execute()
        )
    except ProgrammingError:
        # This could happen if we are trying to insert the same record twice.
        offending_reference_pk = [pk for pk, count in Counter([getattr(r, first_conflict_target_name) for r in results]).items() if count > 1]
        if len(offending_reference_pk) > 1:
            log.error(f"Tried to insert the same record twice:\n" + "\n".join([f"\t{pk}, {v_astra_major_minor}: {count}" for (pk, v_astra_major_minor), count in offending_reference_pk]))
            for r in results:
                if getattr(r, first_conflict_target_name) in offending_reference_pk:
                    log.error(f"Offending record {getattr(r, first_conflict_target_name)}: {r.__data__}")

            if avoid_integrity_exceptions:
                log.error("Going to ignore the second records and try again.")
                pks = set()
                _results = []
                for r in results:
                    if getattr(r, first_conflict_target_name) in pks:
                        continue
                    pks.add(getattr(r, first_conflict_target_name))
                    _results.append(r)

                return bulk_insert_or_replace_pipeline_results(_results, avoid_integrity_exceptions=False)
            else:
                raise

    results_dict = {(getattr(r, first_conflict_target_name), r.v_astra // 1000): r for r in results}
    try:
        for task_pk, pk, v_astra, created in q:
            r = results_dict.pop((pk, v_astra // 1000))
            r.__data__.update(task_pk=task_pk, created=created)
            r._dirty.clear()
            yield r
    except:
        ...

    if len(results_dict) > 0:
        raise IntegrityError("Failed to insert all results into the database.")



def _pipeline_result_is_newer(output_model, pipeline, current_version):
    """
    An expression that is true when the source has a result from `pipeline` that is newer than
    the `output_model` row (e.g. an astraStar product status).

    A pipeline re-run updates its result in place without changing the source, so this is how a
    product built from that result knows it is stale.
    """
    from peewee import fn, SQL
    from astra.models.source import Source
    from astra.products.pipeline_registry import PIPELINES
    from astra.products.utils import resolve_model

    spec = PIPELINES[pipeline]
    pipeline_model = resolve_model(spec.model)
    where = (
        (pipeline_model.source_pk == Source.pk)
    &   (pipeline_model.v_astra_major_minor == current_version)
    &   (pipeline_model.modified > output_model.modified)
    )
    if spec.where is not None:
        where &= spec.where(pipeline_model)
    return fn.EXISTS(pipeline_model.select(SQL("1")).where(where))


def generate_queries_for_task(
    task,
    input_model=None,
    sdss_ids=None,
    limit=None,
    page=None,
    missing_only=False,
    pipeline=None,
):
    """
    Generate queries for input data that need to be processed by the given task.

    Queries will be ordered by modified time (most recent first).

    :param task:
        The task name, or callable.

    :param input_model: [optional]
        The input spectrum model. If `None` is given then a query will be generated for each
        spectrum model expected by the task, based on the task function signature.

    :param sdss_ids: [optional]
        A list of SDSS IDs to filter the input model.

    :param limit: [optional]
        Limit the number of rows for each spectrum model query.

    :param missing_only: [optional]
        If True, only include rows that are missing from the output model.
        Otherwise, things will be included if they have a more recent modified time.

    :param pipeline: [optional]
        If given, and the task's output model has a `pipeline` field, only rows for this
        pipeline will count as an existing output when deciding what still needs processing.
    """
    from astra.models.source import Source
    from astra.models.spectrum import Spectrum

    current_version = version_string_to_integer(__version__) // 1000

    fun = resolve_task(task)

    if input_model is None:
        try:
            input_models = expects_spectrum_types(fun)
        except:
            input_models = expects_source_types(fun)
    else:
        input_models = (resolve_model(input_model), )

    output_model = get_return_type(fun)
    group_by_string = get_task_group_by_string(fun)

    for input_model in input_models:
        if input_model == Source:

            where = output_model.source_pk.is_null()
            if not missing_only:
                where |= (input_model.modified > output_model.modified)
                # Products built from a pipeline's results (e.g. astraStar) are also stale when
                # that pipeline has a newer result, which does not change the source.
                if pipeline is not None and hasattr(output_model, "pipeline"):
                    where |= _pipeline_result_is_newer(output_model, pipeline, current_version)

            if sdss_ids is not None:
                where &= (Source.sdss_id.in_(sdss_ids))

            on = (
                (output_model.v_astra_major_minor == current_version)
            &   (Source.pk == output_model.source_pk)
            )
            if pipeline is not None and hasattr(output_model, "pipeline"):
                on &= (output_model.pipeline == pipeline)

            q = (
                Source
                .select()
                .join(output_model, JOIN.LEFT_OUTER, on=on)
                .where(where)
                .order_by(Source.modified.desc(), Source.pk)
            )
        else:
            where = output_model.spectrum_pk.is_null()
            if not missing_only:
                where |= (input_model.modified > output_model.modified)

            if sdss_ids is not None:
                where &= (Source.sdss_id.in_(sdss_ids))

            on = (
                (output_model.v_astra_major_minor == current_version)
            &   (input_model.spectrum_pk == output_model.spectrum_pk)
            )
            if pipeline is not None and hasattr(output_model, "pipeline"):
                on &= (output_model.pipeline == pipeline)

            q = (
                input_model
                .select(input_model, Source)
                .join(Source, attr="source")
                .switch(input_model)
                .join(Spectrum)
                .join(output_model, JOIN.LEFT_OUTER, on=on)
                .where(where)
                .order_by(input_model.modified.desc(), input_model.spectrum_pk)
            )
        if group_by_string is not None:
            group_by_resolved = []
            for item in eval(group_by_string):
                if isinstance(item, str):
                    group_by_resolved.append(getattr(input_model, item))
                else:
                    group_by_resolved.append(item)

            q = q.group_by(*group_by_resolved)

        if limit is not None:
            if page is not None:
                q = q.paginate(page, limit)
            else:
                q = q.limit(limit)
        yield (input_model, q)


try:
    config = get_config(NAME)

except FileNotFoundError:
    log.exception(f"No configuration file found for {NAME}:")
