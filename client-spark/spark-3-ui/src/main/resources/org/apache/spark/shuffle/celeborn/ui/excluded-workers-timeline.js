/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/* global vis */

// Written for both vis.js 4.21 (Spark 3.0 to 3.3) and vis-timeline 7 (Spark 3.4 and later).
function drawCelebornExcludedWorkers(data) {
  var graphContainer = document.getElementById("celeborn-excluded-workers-graph");
  if (graphContainer.offsetParent !== null) {
    drawCelebornExcludedWorkersTimeline(data);
    return;
  }
  // vis.js cannot size the charts inside a collapsed section, so they are drawn on first expand.
  var observer = new MutationObserver(function () {
    if (graphContainer.offsetParent !== null) {
      observer.disconnect();
      drawCelebornExcludedWorkersTimeline(data);
    }
  });
  observer.observe(
    graphContainer.closest(".collapsible-table"), {attributes: true, attributeFilter: ["class"]});
}

function drawCelebornExcludedWorkersTimeline(data) {
  // Indexes into the counts, and the group ids of the chart.
  var EXCLUDED = 0;
  var SHUTTING = 1;
  var GROUPS = ["excluded", "shutting"];

  var historyTrimmed = data.changes.length > 0 && data.changes[0].sequence > 1;
  var states = [];
  if (!historyTrimmed) {
    states.push({time: data.start, counts: [0, 0]});
  }
  data.changes.forEach(function (change) {
    var counts = [change.excluded, change.shutting];
    if (states.length === 0) {
      states.push({time: change.time, counts: counts});
      return;
    }
    var last = states[states.length - 1];
    if (change.time === last.time) {
      last.counts = counts;
    } else {
      states.push({time: change.time, counts: counts});
    }
  });

  // Each count holds until the next change, so the line steps instead of interpolating.
  var points = [];
  var maxCount = 0;
  states.forEach(function (state, i) {
    [EXCLUDED, SHUTTING].forEach(function (group) {
      if (i > 0 && state.time > states[i - 1].time) {
        points.push({x: state.time - 1, y: states[i - 1].counts[group], group: GROUPS[group]});
      }
      points.push({x: state.time, y: state.counts[group], group: GROUPS[group]});
      maxCount = Math.max(maxCount, state.counts[group]);
    });
  });
  var last = states[states.length - 1];
  [EXCLUDED, SHUTTING].forEach(function (group) {
    points.push({x: data.end, y: last.counts[group], group: GROUPS[group]});
  });

  var start = new Date(data.start);
  var end = new Date(data.end);
  var windowOptions = {
    start: start,
    end: end,
    min: start,
    max: end,
    zoomKey: "ctrlKey",
    moveable: true,
    zoomable: true,
    showCurrentTime: false,
    moment: function (date) {
      return vis.moment(date).utc();
    }
  };

  // The shuffles below share the time axis of the chart, so only the lower one is labelled.
  var hasShuffles = data.shuffles.length > 0;
  var graphContainer = document.getElementById("celeborn-excluded-workers-graph");
  var graph = new vis.Graph2d(
    graphContainer,
    new vis.DataSet(points),
    new vis.DataSet([
      {id: GROUPS[EXCLUDED], content: "Excluded workers"},
      {id: GROUPS[SHUTTING], content: "Shutting down workers"}
    ]),
    Object.assign({
      height: "220px",
      style: "line",
      interpolation: false,
      drawPoints: false,
      shaded: false,
      showMajorLabels: !hasShuffles,
      showMinorLabels: !hasShuffles,
      legend: {enabled: true, left: {position: "top-left"}},
      dataAxis: {
        left: {
          range: {min: 0, max: maxCount + 1},
          title: {text: "Workers"},
          format: function (value) {
            return Math.round(value) === value ? String(value) : "";
          }
        }
      }
    }, windowOptions));

  var timelines = [graph];
  var shufflesContainer = document.getElementById("celeborn-excluded-workers-shuffles");
  // An empty label would make the unlabelled bars shorter than the labelled ones.
  var NO_LABEL = "\u00a0";
  var shufflesById = {};
  data.shuffles.forEach(function (shuffle) {
    shufflesById[shuffle.id] = shuffle;
  });
  var measure = document.createElement("canvas").getContext("2d");
  measure.font = window.getComputedStyle(shufflesContainer).font;
  function labelWidth(label) {
    // The padding and borders of a bar.
    return measure.measureText(label).width + 14;
  }
  if (hasShuffles) {
    // Lines the shuffles up with the chart, whose time axis starts right of the count axis.
    var alignShuffles = function () {
      var plot = graphContainer.querySelector(".vis-panel.vis-center");
      if (plot && plot.offsetLeft > 0) {
        shufflesContainer.style.marginLeft = plot.offsetLeft + "px";
      }
    };
    alignShuffles();
    graph.on("changed", alignShuffles);
    var shuffleItems = new vis.DataSet(data.shuffles.map(function (shuffle) {
      return {
        id: shuffle.id,
        content: NO_LABEL,
        title: shuffle.title,
        start: new Date(shuffle.start),
        end: new Date(shuffle.end === null ? data.end : shuffle.end),
        className: shuffle.end === null ? "celeborn-shuffle-uncommitted" : "celeborn-shuffle"
      };
    }));
    var shuffles = new vis.Timeline(
      shufflesContainer,
      shuffleItems,
      Object.assign({
        stack: true,
        orientation: {axis: "bottom", item: "top"},
        selectable: false,
        maxHeight: "240px",
        verticalScroll: true,
        margin: {item: {horizontal: 0, vertical: 2}}
      }, windowOptions));
    timelines.push(shuffles);

    // Over a long application most shuffles are a few pixels wide, so a shuffle is only
    // labelled while its label fits in its bar. The full details stay on hover.
    var labels = {};
    var labelShuffles = function () {
      var range = shuffles.getWindow();
      var plot = shufflesContainer.querySelector(".vis-panel.vis-center");
      if (!plot || range.end <= range.start) {
        return;
      }
      var pixelsPerMs = plot.clientWidth / (range.end - range.start);
      var updates = [];
      shuffleItems.forEach(function (item) {
        var shuffle = shufflesById[item.id];
        var fits = (item.end - item.start) * pixelsPerMs >= labelWidth(shuffle.content);
        var label = fits ? shuffle.content : NO_LABEL;
        if (labels[item.id] !== label) {
          labels[item.id] = label;
          updates.push({id: item.id, content: label});
        }
      });
      if (updates.length > 0) {
        shuffleItems.update(updates);
      }
    };
    labelShuffles();
    shuffles.on("rangechanged", labelShuffles);
  } else {
    shufflesContainer.style.display = "none";
  }
  timelines.forEach(function (source) {
    var follow = function (props) {
      if (props.byUser) {
        timelines.forEach(function (target) {
          if (target !== source) {
            target.setWindow(props.start, props.end, {animation: false});
          }
        });
      }
    };
    source.on("rangechange", follow);
    source.on("rangechanged", function (props) {
      follow(props);
      // vis.js 4 leaves the time axis of Graph2d at the previous window until the next redraw.
      timelines.forEach(function (timeline) {
        timeline.redraw();
      });
    });
  });

  function stateAt(time) {
    var found = null;
    for (var i = 0; i < states.length && states[i].time <= time; i++) {
      found = i;
    }
    return found;
  }

  function describe(index) {
    var state = states[index];
    return "<div><strong>Since " + vis.moment(state.time).utc().format("YYYY-MM-DD HH:mm:ss") +
      " UTC</strong></div>" +
      "<div>Excluded: " + state.counts[EXCLUDED] +
      " | Shutting down: " + state.counts[SHUTTING] + "</div>";
  }

  var UNKNOWN_BEFORE =
    "<div><strong>Unknown</strong></div>" +
    "<div>Earlier excluded-worker history was not retained.</div>";

  var tooltip = document.getElementById("celeborn-excluded-workers-tooltip");
  var shownIndex = null;
  graphContainer.addEventListener("mousemove", function (event) {
    var props = graph.getEventProperties(event);
    if (!props || !props.time || isNaN(props.time.getTime())) {
      tooltip.style.display = "none";
      shownIndex = null;
      return;
    }
    var index = stateAt(props.time.getTime());
    if (index === null) {
      if (historyTrimmed && states.length > 0 && props.time.getTime() < states[0].time) {
        if (shownIndex !== -1) {
          tooltip.innerHTML = UNKNOWN_BEFORE;
          shownIndex = -1;
        }
      } else {
        tooltip.style.display = "none";
        shownIndex = null;
        return;
      }
    } else if (index !== shownIndex) {
      tooltip.innerHTML = describe(index);
      shownIndex = index;
    }
    var bounds = graphContainer.getBoundingClientRect();
    var x = event.clientX - bounds.left;
    tooltip.style.display = "block";
    tooltip.style.top = (event.clientY - bounds.top + 16) + "px";
    tooltip.style.left = (x > bounds.width / 2 ? x - tooltip.offsetWidth - 16 : x + 16) + "px";
  });
  graphContainer.addEventListener("mouseleave", function () {
    tooltip.style.display = "none";
  });
}
