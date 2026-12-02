# Postpro-Model
from cmath import e
from distutils.command.config import config
import logging
import os
import pydsm
from pydsm.analysis import postpro
import json
import yaml
import sys

logger = logging.getLogger(__name__)


def _get_default_location_files():
    """Return paths to the bundled default station CSVs shipped with dsm2ui."""
    import pathlib
    data_dir = pathlib.Path(__file__).parent / "data"
    return {
        "EC": str(data_dir / "calibration_ec_stations.csv"),
        "FLOW": str(data_dir / "calibration_flow_stations.csv"),
        "STAGE": str(data_dir / "calibration_stage_stations.csv"),
    }


def _fill_null_location_files(config_data):
    """Replace null entries in location_files_dict with the bundled default CSVs.

    When ``calib postpro setup-from-datastore`` (or ``setup``) writes a config
    without a custom station list, it stores ``null`` for each vartype.  The
    interactive ``calib ui plot`` resolves these via ``_resolve_config`` in
    calibplotui.py; this function provides the same substitution for the
    ``calib postpro run`` CLI path so both routes behave identically.
    """
    defaults = _get_default_location_files()
    loc = config_data.get("location_files_dict") or {}
    for vt, default_path in defaults.items():
        if not loc.get(vt):   # None, empty string, or missing key → use bundled
            loc[vt] = default_path
            logger.debug("location_files_dict[%s] was null — using bundled default: %s", vt, default_path)
    config_data["location_files_dict"] = loc


def _worker_init():
    """Initializer for each ProcessPoolExecutor worker process.

    Spawned processes don't inherit log handlers, so we set them up here.
    Panel extension must also be initialised before the first plot is built.
    """
    from dsm2ui._logging import setup_logging
    setup_logging()
    import panel as pn
    pn.extension()


# dask is a parallel processing library. Using it will save a lot of time, but error
# messages will not be as helpful, so set to False for debugging.
# Another option is to set scheduler (below) to single_threaded

import dask
from concurrent.futures import ProcessPoolExecutor, as_completed
from dask.distributed import Client, LocalCluster
from . import calibplot
from . import calib_heatmap
import pyhecdss
import panel as pn
import pandas as pd
import holoviews as hv
import json
import sys


class DaskCluster:
    def __init__(self, config_data):
        self.client = None
        self.dask_options_dict = config_data["dask_options_dict"]

    def start_local_cluster(self):
        cluster = LocalCluster(
            n_workers=self.dask_options_dict["n_workers"],
            threads_per_worker=self.dask_options_dict["threads_per_worker"],
            memory_limit=self.dask_options_dict["memory_limit"],
        )  # threads_per_worker=1 needed if using numba :(
        self.client = Client(cluster)

    def stop_local_cluster(self):
        self.client.shutdown()
        self.client = None


def run_all(processors):
    tasks = [
        dask.delayed(postpro.run_processor)(
            processor,
            dask_key_name=f"{processor.study.name}::{processor.location.name}/{processor.vartype.name}",
        )
        for processor in processors
    ]
    dask.compute(tasks)
    # to use only one processor. Also prints more helpful messages
    #     dask.compute(tasks, scheduler='single-threaded')


def postpro_model(cluster, config_data, use_dask, skip_if_cached=False):
    # Setup for EC, FLOW, STAGE
    vartype_dict = config_data["vartype_dict"]
    # this specifies the files that are to be post-processed. Using study_files_dict resulted in all study files being post-processed.
    postpro_model_dict = config_data["postpro_model_dict"]
    location_files_dict = config_data["location_files_dict"]
    vartype_timewindow_dict = config_data["vartype_timewindow_dict"]

    try:
        for var_name in vartype_dict:
            vartype = postpro.VarType(var_name, vartype_dict[var_name])
            if vartype_timewindow_dict[vartype.name] is not None:
                logger.info("Processing model %s data", vartype.name)
                for study_name in postpro_model_dict:
                    dssfile = postpro_model_dict[study_name]
                    # catalog the DSS file. If you don't do this, processes are likely to fail the first time you run them with an
                    # uncataloged DSS File, if you are using dask.
                    pyhecdss.DSSFile(dssfile).catalog()
                    locationfile = location_files_dict[vartype.name]
                    units = vartype.units
                    observed = False
                    processors = postpro.build_processors(
                        dssfile, locationfile, vartype.name, units, study_name, observed
                    )
                    logger.info("Processing %s for study: %s", vartype.name, study_name)
                    if use_dask:
                        run_all(processors)
                    else:
                        for p in processors:
                            postpro.run_processor(p, skip_if_cached=skip_if_cached)
    except Exception as e:
        logger.exception("Error in postpro_model: %s", e)
    finally:
        # Always shut down the cluster when done.
        if use_dask:
            cluster.stop_local_cluster()


def postpro_observed(cluster, config_data, use_dask):
    # Setup for EC, FLOW, STAGE
    vartype_dict = config_data["vartype_dict"]
    observed_files_dict = config_data["observed_files_dict"]
    location_files_dict = config_data["location_files_dict"]
    vartype_timewindow_dict = config_data["vartype_timewindow_dict"]

    try:
        for vartype in vartype_dict:
            if vartype_timewindow_dict[vartype] is not None:
                dssfile = observed_files_dict.get(vartype)
                location_file = location_files_dict.get(vartype)
                if dssfile is None or location_file is None:
                    logger.warning(
                        "Skipping observed %s: missing %s in config",
                        vartype,
                        "observed_files_dict" if dssfile is None else "location_files_dict",
                    )
                    continue
                logger.info("Processing observed %s data", vartype)
                # catalog the DSS file. If you don't do this, processes are likely to fail the first time you run them with an
                # uncataloged DSS File, if you are using dask.
                pyhecdss.DSSFile(dssfile).catalog()
                units = vartype_dict[vartype]
                study_name = "Observed"
                observed = True
                processors = postpro.build_processors(
                    dssfile, location_file, vartype, units, study_name, observed
                )
                if use_dask:
                    run_all(processors)
                else:
                    for p in processors:
                        postpro.run_processor(p)
    finally:
        # Always shut down the cluster when done.
        if use_dask:
            cluster.stop_local_cluster()


# Build and save plot for each location
def export_svg(plot, fname):
    """This doesn't work. It would be very useful."""
    """ export holoview object to filename fname """
    from bokeh.io import export_svgs

    p = hv.render(plot, backend="bokeh")
    p.output_backend = "svg"
    export_svgs(p, filename=fname)


def save_to_graphics_format(calib_plot_template, fname):
    try:
        calib_plot_template.save(fname)
    except Exception as e:
        logger.error("Unable to save plot to %s: %s: %s", fname, type(e).__name__, e)


def build_plot(
    config_data,
    studies,
    location,
    vartype,
    gate_studies=None,
    gate_locations=None,
    gate_vartype=None,
    invert_timewindow_exclusion=False,
    remove_data_above_threshold=True,
    metrics_table_list=None,
):
    # def build_plot(config_data, studies, location, vartype):
    options_dict = config_data["options_dict"]
    inst_plot_timewindow_dict = config_data["inst_plot_timewindow_dict"]
    inst_plot_timewindow = inst_plot_timewindow_dict[vartype.name]
    timewindow_dict = config_data["timewindow_dict"]
    vartype_timewindow_dict = config_data["vartype_timewindow_dict"]
    timewindow = timewindow_dict[vartype_timewindow_dict[vartype.name]]
    tech_memo_validation_metrics = (
        options_dict["tech_memo_validation_metrics"]
        if "tech_memo_validation_metrics" in options_dict
        else False
    )
    manuscript_layout = (
        options_dict["manuscript_layout"]
        if "manuscript_layout" in options_dict
        else False
    )
    include_inst_plot_dict = (
        config_data["include_inst_plot_dict"]
        if "include_inst_plot_dict" in config_data
        else None
    )
    zoom_inst_plot = options_dict["zoom_inst_plot"]
    gate_file_dict = (
        config_data["gate_file_dict"] if "gate_file_dict" in config_data else None
    )
    mask_plot_metric_data = (
        options_dict["mask_plot_metric_data"]
        if "mask_plot_metric_data" in options_dict
        else True
    )

    include_metrics_table_on_plot_layout = (
        options_dict["include_metrics_table_on_plot_layout"]
        if "include_metrics_table_on_plot_layout" in options_dict
        else True
    )

    # Flow and stage are tidal (also certain water quality constituents)
    tidal_data = vartype.name != "EC"
    if location == "RSAC128-RSAC123":
        logger.debug("cross-delta flow: disabling tidal template")
        tidal_data = False
    flow_in_thousands = vartype.name == "FLOW"
    units = vartype.units
    include_kde_plots = options_dict["include_kde_plots"]

    include_inst_plot = True
    if include_inst_plot_dict is None:
        if vartype.name == "EC":
            include_inst_plot = False
    else:
        if vartype.name in include_inst_plot_dict:
            include_inst_plot = include_inst_plot_dict[vartype.name]
        else:
            if vartype.name == "EC":
                include_inst_plot = False

    calib_plot_template_dict, metrics_df, failed_studies = calibplot.build_calib_plot_template(
        studies,
        location,
        vartype,
        timewindow,
        include_inst_plot,
        tidal_template=tidal_data,
        flow_in_thousands=flow_in_thousands,
        units=units,
        inst_plot_timewindow=inst_plot_timewindow,
        include_kde_plots=include_kde_plots,
        zoom_inst_plot=zoom_inst_plot,
        invert_timewindow_exclusion=invert_timewindow_exclusion,
        remove_data_above_threshold=remove_data_above_threshold,
        mask_data=mask_plot_metric_data,
        tech_memo_validation_metrics=tech_memo_validation_metrics,
        manuscript_layout=manuscript_layout,
        metrics_table_list=metrics_table_list,
        include_metrics_table_on_plot_layout=include_metrics_table_on_plot_layout,
    )

    # calib_plot_template, metrics_df = \
    #     calibplot.build_calib_plot_template(studies, location, vartype, timewindow, \
    #         tidal_template=flow_or_stage, flow_in_thousands=flow_in_thousands, units=units,inst_plot_timewindow=inst_plot_timewindow, include_kde_plots=include_kde_plots,
    #         zoom_inst_plot=zoom_inst_plot)
    if calib_plot_template_dict is None:
        logger.warning("build_plot: failed to create plots for %s / %s", location.name, vartype.name)
    if metrics_df is None:
        logger.warning("build_plot: failed to create metrics for %s / %s", location.name, vartype.name)
    else:
        location_list = []
        for r in range(metrics_df.shape[0]):
            location_list.append(location)
        metrics_df["Location"] = location_list
        # move Location column to beginning
        cols = list(metrics_df)
        cols.insert(0, cols.pop(cols.index("Location")))
        metrics_df = metrics_df.loc[:, cols]
    return calib_plot_template_dict, metrics_df, failed_studies


def build_and_save_plot(
    config_data,
    studies,
    location,
    vartype,
    gate_studies=None,
    gate_locations=None,
    gate_vartype=None,
    write_html=False,
    write_graphics=True,
    output_format="png",
    metrics_table_list=None,
    _progress_label=None,
):
    import time as _time
    _t0 = _time.monotonic()
    _label = _progress_label or f"{location.name}/{vartype.name}"
    logger.info("[plot] START  %s", _label)
    # def build_and_save_plot(config_data, studies, location, vartype, write_html=False, write_graphics=True, output_format='png')
    study_files_dict = config_data["study_files_dict"]
    options_dict = config_data["options_dict"]
    output_plot_dir = options_dict["output_folder"]
    logger.debug("Output folder: %s", output_plot_dir)
    mask_data = (
        options_dict["mask_plot_metric_data"]
        if "mask_plot_metric_data" in options_dict
        else True
    )

    calib_plot_template_dict, metrics_df, _ = build_plot(
        config_data,
        studies,
        location,
        vartype,
        gate_studies=gate_studies,
        gate_locations=gate_locations,
        gate_vartype=gate_vartype,
        metrics_table_list=metrics_table_list,
    )

    metrics_df_masked_time_period = None
    if calib_plot_template_dict is not None:
        calib_plot_template_with_toolbar = calib_plot_template_dict["with"]
        calib_plot_template_without_toolbar = calib_plot_template_dict["without"]
        # calib_plot_template, metrics_df = build_plot(config_data, studies, location, vartype)
        if calib_plot_template_dict is None:
            logger.warning("Failed to create plots for %s / %s", location.name, vartype.name)
        if metrics_df is None:
            logger.warning("Failed to create metrics for %s / %s", location.name, vartype.name)
        output_template_with_toolbar = calib_plot_template_with_toolbar
        output_template_without_toolbar = calib_plot_template_without_toolbar

        time_window_exclusion_list = location.time_window_exclusion_list
        threshold_value = location.threshold_value
        # calib_plot_template_masked_time_period = None
        
        create_second_panel = (True if (mask_data and ((time_window_exclusion_list is not None and len(time_window_exclusion_list) > 0) or 
                                                       (threshold_value is not None and len(str(threshold_value)) > 0))) else False)

        if create_second_panel:
            (
                calib_plot_template_masked_time_period_dict,
                metrics_df_masked_time_period,
                _,
            ) = build_plot(
                config_data,
                studies,
                location,
                vartype,
                gate_studies=gate_studies,
                gate_locations=gate_locations,
                gate_vartype=gate_vartype,
                invert_timewindow_exclusion=True,
                remove_data_above_threshold=False,
                metrics_table_list=metrics_table_list,
            )
            # calib_plot_template, metrics_df = build_plot(config_data, studies, location, vartype)
            if calib_plot_template_masked_time_period_dict is None:
                logger.warning("Failed to create plots for masked time period: %s / %s", location.name, vartype.name)
            if metrics_df_masked_time_period is None:
                logger.warning("Failed to create metrics for masked time period: %s / %s", location.name, vartype.name)
            calib_plot_template_masked_time_period_with_toolbar = (
                calib_plot_template_masked_time_period_dict["with"]
            )
            calib_plot_template_masked_time_period_without_toolbar = (
                calib_plot_template_masked_time_period_dict["without"]
            )
            # This puts the two calib plots templates side by side, with the
            # data removed from the masked time periods on the right,
            # and the data removed from outside the masked time periods on the left
            output_template_with_toolbar = pn.Row(
                calib_plot_template_with_toolbar,
                calib_plot_template_masked_time_period_with_toolbar,
            )
            output_template_without_toolbar = pn.Row(
                calib_plot_template_without_toolbar,
                calib_plot_template_masked_time_period_without_toolbar,
            )

        os.makedirs(output_plot_dir, exist_ok=True)
        # save plot to html and/or png file

        if (
            calib_plot_template_with_toolbar is not None
            and calib_plot_template_without_toolbar is not None
        ):
            if write_html:
                logger.info("Writing HTML: %s%s_%s.html", output_plot_dir, location.name, vartype.name)
                output_template_with_toolbar.save(
                    f"{output_plot_dir}{location.name}_{vartype.name}.html",
                    title=location.name,
                )
            if write_graphics:
                logger.info("Writing PNG: %s%s_%s.png", output_plot_dir, location.name, vartype.name)
                save_to_graphics_format(
                    output_template_without_toolbar,
                    f"{output_plot_dir}{location.name}_{vartype.name}.png",
                )
        #         export_svg(calib_plot_template,f'{output_plot_dir}{location.name}_{vartype.name}.svg')
    else:
        logger.warning(
            "No data for location %s — skipping output (no data in specified time period)",
            location.name,
        )

    if metrics_df is not None:
        location_list = []
        for r in range(metrics_df.shape[0]):
            location_list.append(location)
        metrics_df["Location"] = location_list
        # move Location column to beginning
        cols = list(metrics_df)
        cols.insert(0, cols.pop(cols.index("Location")))
        metrics_df = metrics_df.loc[:, cols]

        # files for individual studies
        for study in study_files_dict:
            metrics_df[metrics_df.index == study].to_csv(
                output_plot_dir
                + "0_summary_statistics_unmasked_"
                + study
                + "_"
                + vartype.name
                + "_"
                + location.name
                + ".csv"
            )
            # metrics_df[metrics_df.index==study].to_html(output_plot_dir+'0_summary_statistics_'+study+'_'+vartype.name+'_'+location.name+'.html')

    if metrics_df_masked_time_period is not None:
        location_list = []
        for r in range(metrics_df_masked_time_period.shape[0]):
            location_list.append(location)
        metrics_df_masked_time_period["Location"] = location_list
        # move Location column to beginning
        cols = list(metrics_df_masked_time_period)
        cols.insert(0, cols.pop(cols.index("Location")))
        metrics_df_masked_time_period = metrics_df_masked_time_period.loc[:, cols]

        # files for individual studies
        for study in study_files_dict:
            metrics_df_masked_time_period[
                metrics_df_masked_time_period.index == study
            ].to_csv(
                output_plot_dir
                + "0_summary_statistics_masked_time_period_"
                + study
                + "_"
                + vartype.name
                + "_"
                + location.name
                + ".csv"
            )
    logger.info("[plot] DONE   %s  (%.1fs)", _label, _time.monotonic() - _t0)
    return


# merge study statistics files
def merge_statistics_files(vartype, config_data):
    """Statistics files are written for each individual run, which is necessary (?) with dask
    This method merges all of them.
    """
    options_dict = config_data["options_dict"]
    col_rename_dict = {
        "regression_equation": "Equation",
        "r2": "R Squared",
        "mean_error": "Mean Error",
        "nmean_error": "NMean Error",
        "nmse": "NMSE",
        "nrmse": "NRMSE",
        "nash_sutcliffe": "NSE",
        "percent_bias": "PBIAS",
        "rsr": "RSR",
        "rmse": "RMSE",
        "mnly_regression_equation": "Mnly Equation",
        "mnly_r2": "Mnly R Squared",
        "mnly_mean_err": "Mnly Mean Err",
        "mnly_mean_error": "Mnly Mean Err",
        "mnly_nmean_error": "Mnly NMean Err",
        "mnly_nmse": "Mnly NMSE",
        "mnly_nrmse": "Mnly NRMSE",
        "mnly_nash_sutcliffe": "Mnly NSE",
        "mnly_kge": "Mnly KGE",
        "mnly_percent_bias": "Mnly PBIAS",
        "mnly_rsr": "Mnly RSR",
        "mnly_rmse": "Mnly RMSE",
        "Study": "Study",
        "Amp Avg %Err": "Amp Avg %Err",
        "Avg Phase Err": "Avg Phase Err",
    }

    import glob, os

    logger.info("Merging statistics files for vartype: %s", vartype.name)
    filename_prefix_list = [
        "summary_statistics_masked_time_period_",
        "summary_statistics_unmasked_",
    ]
    for fp in filename_prefix_list:
        output_dir = options_dict["output_folder"]
        os.makedirs(output_dir, exist_ok=True)
        files = glob.glob(output_dir + "0_" + fp + "*" + vartype.name + "*.csv")
        # files = glob.glob(output_dir + '0_summary_statistics_*'+vartype.name+'*.csv')
        frames = []
        for f in files:
            frames.append(pd.read_csv(f))
        if len(frames) > 0:
            result_df = pd.concat(frames)

            result_df.rename(columns=col_rename_dict, inplace=True)

            result_df.sort_values(
                by=["Location", "DSM2 Run"], inplace=True, ascending=True
            )
            # result_df.to_csv(output_dir + '1_summary_statistics_all_'+vartype.name+'.csv', index=False)
            result_df.to_csv(
                output_dir + "1_" + fp + "all_" + vartype.name + ".csv", index=False
            )
            for f in files:
                os.remove(f)
                logger.debug("Removed temp statistics file: %s", f)


def postpro_heatmaps(cluster, config_data, use_dask):
    options_dict = config_data["options_dict"]
    heatmap_options_dict = config_data["heatmap_options_dict"]
    calib_metric_csv_filenames_dict = config_data["calib_metric_csv_filenames_dict"]
    station_order_file = heatmap_options_dict["station_order_file"]
    base_run_name = heatmap_options_dict["base_run"]
    run_name = heatmap_options_dict["alt_run"]
    metrics_list = heatmap_options_dict["metrics_list"]
    base_diff_type = heatmap_options_dict["base_diff_type"]
    heatmap_width = heatmap_options_dict["heatmap_width"]
    process_heatmap_vartype_dict = config_data["process_heatmap_vartype_dict"]

    calib_heatmap.create_save_heatmaps(
        calib_metric_csv_filenames_dict,
        station_order_file,
        base_run_name,
        run_name,
        metrics_list,
        heatmap_width=heatmap_width,
        process_vartype_dict=process_heatmap_vartype_dict,
        base_diff_type=base_diff_type,
    )


def postpro_validation_bar_charts(
    cluster, config_data, write_graphics=True, write_html=True
):
    """
    Creates bar charts for technical memo validation section
    """
    validation_bar_chart_options_dict = config_data["validation_bar_chart_options_dict"]
    validation_metric_csv_filenames_dict = validation_bar_chart_options_dict[
        "validation_metric_csv_filenames_dict"
    ]
    validation_plot_output_folder = validation_bar_chart_options_dict[
        "validation_plot_output_folder"
    ]
    vartype_to_station_list_dict = validation_bar_chart_options_dict[
        "vartype_to_station_list_dict"
    ]
    calibplot.create_validation_bar_charts(
        validation_plot_output_folder,
        validation_metric_csv_filenames_dict,
        vartype_to_station_list_dict,
    )


def postpro_copy_plot_files(cluster, config_data):
    '''
    This method copies the files to new names with a number in the filename, so that they can be dragged 
    into Word in the desired order. The new names are specified in the config file, and the files are 
    copied to the output folder.  Order may not be preserved if large number of files are dragged, 
    or if files are dragged from a network drive. 
    '''
    import shutil
    options_dict = config_data["options_dict"]
    plot_file_copying_options_dict = config_data["plot_file_copying_options_dict"]
    plot_types_to_copy_dict = plot_file_copying_options_dict["plot_types_to_copy_dict"]
    for constituent in plot_types_to_copy_dict:
        plot_file_prefix = plot_types_to_copy_dict[constituent]
        # location list is a list of locations, for example, RSAC155
        output_folder = options_dict["output_folder"]
        location_list = plot_file_copying_options_dict[plot_file_prefix]
        #     now copy the files...
        i = 0
        for location in location_list:
            infile = output_folder + location + "_" + constituent + ".png"
            plot_num_string = '0000' + str(i)
            plot_num_string = plot_num_string[-4:]
            outfile = output_folder + plot_file_prefix + "_" + plot_num_string + "_" + location + ".png"
            logger.debug("Copying: %s -> %s", infile, outfile)
            try:
                shutil.copy2(infile, outfile)
            except FileNotFoundError:
                logger.warning("File not found when copying: %s -> %s", infile, outfile)
            i += 1


def postpro_plots(cluster, config_data, use_dask, skip_if_cached=False, n_workers=1):
    vartype_dict = config_data["vartype_dict"]
    location_files_dict = config_data["location_files_dict"]
    observed_files_dict = config_data["observed_files_dict"]
    study_files_dict = config_data["study_files_dict"]
    if not skip_if_cached:
        # Clear stale diskcache so old datetime64[ns] entries don't cause dtype mismatches
        _all_dssfiles = set(
            f for f in list(observed_files_dict.values()) + list(study_files_dict.values())
            if f is not None
        )
        for _dssfile in _all_dssfiles:
            try:
                postpro.PostProCache(_dssfile).clear()
                logger.debug("Cleared postpro cache for %s", _dssfile)
            except Exception as _e:
                logger.warning("Could not clear postpro cache for %s: %s", _dssfile, _e)
    inst_plot_timewindow_dict = config_data["inst_plot_timewindow_dict"]
    gate_file_dict = (
        config_data["gate_file_dict"] if "gate_file_dict" in config_data else None
    )
    tech_memo_validation_metrics = (
        config_data["tech_memo_validation_metrics"]
        if "tech_memo_validation_metrics" in config_data
        else False
    )
    options_dict = config_data["options_dict"]
    write_graphics = (
        False
        if ("write_graphics" in options_dict and not options_dict["write_graphics"])
        else True
    )
    write_html = (
        False
        if ("write_html" in options_dict and not options_dict["write_html"])
        else True
    )
    gate_location_file_dict = (
        config_data["gate_location_file_dict"]
        if "gate_location_file_dict" in config_data
        else None
    )
    metrics_table_list = (
        options_dict["metrics_table_list"]
        if "metrics_table_list" in options_dict
        else None
    )

    vartype_timewindow_dict = config_data["vartype_timewindow_dict"]

    ## Set options and run processes. If using dask, create delayed tasks
    try:
        gate_vartype = postpro.VarType("POS", "")
        for var_name in vartype_dict:
            vartype = postpro.VarType(var_name, vartype_dict[var_name])
            logger.info("Processing vartype: %s", vartype)
            if vartype_timewindow_dict[vartype.name] is not None:
                # set a separate timewindow for instantaneous plots
                inst_plot_timewindow = inst_plot_timewindow_dict[vartype.name]
                ## Load locations from a .csv file, and create a list of postpro.Location objects
                # The .csv file should have atleast 'Name','BPart' and 'Description' columns
                locationfile = location_files_dict[vartype.name]
                dfloc = postpro.load_location_file(locationfile)
                logger.info("Reading location file: %s", locationfile)
                locations = [
                    postpro.Location(
                        r["Name"],
                        r["BPart"],
                        r["Description"],
                        r["time_window_exclusion_list"],
                        r["threshold_value"],
                    )
                    for i, r in dfloc.iterrows()
                ]

                # now get gate data
                gate_studies = None
                gate_locations = None
                if gate_file_dict is not None and gate_location_file_dict is not None:
                    gate_locationfile = gate_location_file_dict["GATE"]
                    df_gate_loc = postpro.load_location_file(
                        gate_locationfile, gate_data=True
                    )
                    logger.debug("Gate locations loaded: %s", df_gate_loc)
                    gate_locations = [
                        postpro.Location(r["Name"], r["BPart"], r["Description"])
                        for i, r in df_gate_loc.iterrows()
                    ]
                    logger.debug("gate_locations: %s", gate_locations)
                    gate_studies = [
                        postpro.Study("Gate", gate_file_dict[name])
                        for name in gate_file_dict
                    ]

                # create list of postpro.Study objects, with observed Study followed by model Study objects.
                # When no observed DSS is configured for this vartype (quick-compare / baseline-vs-alternative
                # mode, e.g. via `calib postpro setup-compare`), skip the observed study entirely and treat the
                # first model study (insertion order of study_files_dict) as the reference for scatter/metrics.
                model_studies = [
                    postpro.Study(name, study_files_dict[name])
                    for name in study_files_dict
                ]
                obs_dssfile = observed_files_dict.get(vartype.name)
                if obs_dssfile:
                    obs_study = postpro.Study("Observed", obs_dssfile)
                    studies = [obs_study] + model_studies
                else:
                    studies = model_studies

                # now run the processes
                n_locations = len(locations)
                if use_dask:
                    logger.info(
                        "Using Dask for plot generation (%d stations, vartype=%s)",
                        n_locations, vartype.name,
                    )
                    tasks = [
                        dask.delayed(build_and_save_plot)(
                            config_data,
                            studies,
                            location,
                            vartype,
                            write_html=write_html,
                            write_graphics=write_graphics,
                            gate_studies=gate_studies,
                            gate_locations=gate_locations,
                            gate_vartype=gate_vartype,
                            metrics_table_list=metrics_table_list,
                            dask_key_name=f"build_and_save::{location}:{vartype}",
                        )
                        for location in locations
                    ]
                    dask.compute(tasks)
                elif n_workers > 1:
                    import time as _time
                    logger.info(
                        "Generating plots in parallel: %d stations, vartype=%s, workers=%d",
                        n_locations, vartype.name, n_workers,
                    )
                    _t0_all = _time.monotonic()
                    _kwargs = dict(
                        write_html=write_html,
                        write_graphics=write_graphics,
                        gate_studies=gate_studies,
                        gate_locations=gate_locations,
                        gate_vartype=gate_vartype,
                        metrics_table_list=metrics_table_list,
                    )
                    with ProcessPoolExecutor(
                        max_workers=n_workers,
                        initializer=_worker_init,
                        # Recycle workers so memory growth (plot objects, browsers used for PNG export)
                        # stays bounded over a long run.
                        max_tasks_per_child=8,
                    ) as pool:
                        future_to_loc = {
                            pool.submit(
                                build_and_save_plot,
                                config_data, studies, loc, vartype,
                                **_kwargs,
                            ): (i, loc)
                            for i, loc in enumerate(locations, start=1)
                        }
                        for future in as_completed(future_to_loc):
                            _i, loc = future_to_loc[future]
                            try:
                                future.result()
                                logger.info(
                                    "[%d/%d] Done: %s/%s",
                                    _i, n_locations, loc.name, vartype.name,
                                )
                            except Exception as e:
                                logger.error(
                                    "[%d/%d] Unable to create plots/metrics for %s: %s",
                                    _i, n_locations, loc.name, e,
                                )
                    _elapsed = _time.monotonic() - _t0_all
                    logger.info(
                        "Finished %d %s plots in %.0fs (avg %.1fs/station)",
                        n_locations, vartype.name, _elapsed, _elapsed / max(n_locations, 1),
                    )
                else:
                    import time as _time
                    logger.info(
                        "Generating plots sequentially: %d stations, vartype=%s",
                        n_locations, vartype.name,
                    )
                    _t0_all = _time.monotonic()
                    for _i, location in enumerate(locations, start=1):
                        # this try/except is necessary to keep processes running if data
                        # are not found for a station. However, this must be temporarily disabled for debugging
                        try:
                            build_and_save_plot(
                                config_data,
                                studies,
                                location,
                                vartype,
                                write_html=write_html,
                                write_graphics=write_graphics,
                                gate_studies=gate_studies,
                                gate_locations=gate_locations,
                                gate_vartype=gate_vartype,
                                metrics_table_list=metrics_table_list,
                                _progress_label=f"[{_i}/{n_locations}] {location.name}/{vartype.name}",
                            )
                        except Exception as e:
                            logger.error(
                                "[%d/%d] Unable to create plots/metrics for %s: %s",
                                _i, n_locations, location.name, e,
                            )
                    _elapsed = _time.monotonic() - _t0_all
                    logger.info(
                        "Finished %d %s plots in %.0fs (avg %.1fs/station)",
                        n_locations, vartype.name, _elapsed, _elapsed / max(n_locations, 1),
                    )

                merge_statistics_files(vartype, config_data)
    finally:
        if use_dask:
            cluster.stop_local_cluster()


def check_config_data(config_data):
    if (
        "process_vartype_dict" in config_data
        or "vartype_timewindow_dict" not in config_data
    ):
        logger.error(
            "Config file error: 'process_vartype_dict' should be replaced with "
            "'vartype_timewindow_dict'. Example:\n"
            "  vartype_timewindow_dict:\n    EC: qual_tw\n    FLOW: hydro_tw\n    STAGE: hydro_tw\n"
            "Remove 'process_vartype_dict' and/or add 'vartype_timewindow_dict' before re-running."
        )
        exit(0)


def _apply_cache_dir(config_data):
    """Point the post-processing cache at ``options_dict.cache_dir`` (a local folder) if configured.

    The cache is SQLite (diskcache); on a network share it is slow and unsafe with several
    writers. Set through the environment so spawned worker processes inherit it. An already
    set PYDSM_POSTPRO_CACHE_DIR takes precedence over the config.
    """
    cache_dir = ((config_data or {}).get("options_dict") or {}).get("cache_dir")
    if cache_dir and not os.environ.get(postpro.CACHE_DIR_ENV_VAR):
        os.environ[postpro.CACHE_DIR_ENV_VAR] = str(cache_dir)
    if os.environ.get(postpro.CACHE_DIR_ENV_VAR):
        logger.info("Post-processing cache folder: %s", os.environ[postpro.CACHE_DIR_ENV_VAR])


def run_process(process_name, config_filename, use_dask, skip_if_cached=False, n_workers=1):
    """
    process_name (str): should be 'model', 'observed', 'plots', or 'bars'
    config_filename (str): filename of config (json) file
    use_dask (boolean): if true, dask will be used
    n_workers (int): number of parallel worker processes for the 'plots' step (default: 1 = sequential)
    """
    import csv

    config_data = None
    # This enables user to use a json or yaml file. One advantage of yaml is you can add comments.
    # You can use this web page to convert json to yaml: https://codebeautify.org/json-to-yaml
    if ".json" in config_filename:
        # Read Config file
        with open(config_filename) as f:
            config_data = json.load(f)
    elif ".yml" in config_filename or ".yaml" in config_filename:
        # using yaml instead
        with open(config_filename, "r", encoding="utf-8") as stream:
            try:
                config_data = yaml.safe_load(stream)
            except yaml.YAMLError as exc:
                logger.error("YAML parse error in %s: %s", config_filename, exc)
    else:
        logger.error("Config file must be .json, .yml, or .yaml — got: %s", config_filename)
        exit(0)

    logger.debug("Config data loaded from %s", config_filename)
    # YAML auto-parses ISO-date keys (e.g. 2026-06-29) as datetime.date objects.
    # Stringify all dict keys that feed study/model names so they work as HoloViews labels.
    for section in ("study_files_dict", "postpro_model_dict"):
        if config_data and section in config_data and isinstance(config_data[section], dict):
            config_data[section] = {str(k): v for k, v in config_data[section].items()}
    # check data in json or yaml file
    check_config_data(config_data)
    _apply_cache_dir(config_data)

    # Substitute null location file entries with bundled defaults so that
    # 'calib postpro run' behaves the same as 'calib ui plot' when no custom
    # station CSV has been provided.
    _fill_null_location_files(config_data)

    # Create cluster if using dask
    cluster = None
    c_link = None
    if use_dask:
        cluster = DaskCluster(config_data)
        cluster.start_local_cluster()
        logger.debug("Dask cluster started")
    c_link
    if process_name.lower() == "model":
        postpro_model(cluster, config_data, use_dask, skip_if_cached=skip_if_cached)
    elif process_name.lower() == "observed":
        postpro_observed(cluster, config_data, use_dask)
    elif process_name.lower() == "plots":
        postpro_plots(cluster, config_data, use_dask, skip_if_cached=skip_if_cached, n_workers=n_workers)
    elif process_name.lower() == "validation_bar_charts":
        postpro_validation_bar_charts(cluster, config_data)
    elif process_name.lower() == "heatmaps":
        postpro_heatmaps(cluster, config_data, use_dask)
    elif process_name.lower() == "copy_plot_files":
        postpro_copy_plot_files(cluster, config_data)
    else:
        logger.error("Unrecognized process name: %s", process_name)
