# Create figure to help explain the method

# Load packages ---------------------------------------------------------------
library(tidyverse)
library(patchwork)


# Generate sample data ---------------------------------------------------------
set.seed(8675309)

years_of_data <- 25
mean_rainfall <- 800
sd_rainfall <- 200

obs_precip <- rnorm(n = years_of_data, mean = mean_rainfall, sd = sd_rainfall)
reduction_factor_rainfall <- 1.1

data <- tibble(
  "year" = 1:years_of_data,
  "obs_precip" = obs_precip
) |>
  # Natural rainfall
  mutate(
    natural_rainfall = obs_precip * reduction_factor_rainfall
  ) |>
  # Obs streamflow
  mutate(
    q_obs_line = (obs_precip * 0.15) # grey line
  ) |>
  # Qcc
  mutate(
    q_cc_line = (obs_precip * 0.15) # green line
  ) |>
  # Qrp
  mutate(
    q_rp_line = (obs_precip * 0.3) # orange line
  ) |>
  # Qnat
  mutate(
    q_nat_line = (natural_rainfall * 0.3) # purple line
  )


# Pivot for faceting -----------------------------------------------------------
panel_1 <- data |>
  select("obs_precip", "q_obs_line", "q_cc_line") |>
  pivot_longer(
    cols = starts_with("q"),
    names_to = "type",
    values_to = "q"
  ) |>
  add_column(
    panel = "panel_1"
  )

panel_2 <- data |>
  select("obs_precip", "q_rp_line", "q_cc_line") |>
  pivot_longer(
    cols = starts_with("q"),
    names_to = "type",
    values_to = "q"
  ) |>
  add_column(
    panel = "panel_2"
  )


panel_3 <- data |> # I must pivot both
  select("obs_precip", "natural_rainfall", "q_nat_line", "q_rp_line") |>
  pivot_longer(
    cols = starts_with("q"),
    names_to = "type",
    values_to = "q"
  ) |>
  mutate(
    obs_precip = if_else(type == "q_nat_line", natural_rainfall, obs_precip)
  ) |>
  select(!natural_rainfall) |>
  add_column(
    panel = "panel_3"
  )


# Plot -------------------------------------------------------------------------
x_and_y_pos <- rbind(panel_1, panel_2, panel_3) |>
  select(obs_precip, q) |>
  summarise(
    x_pos = min(obs_precip),
    y_pos = max(q)
  )

abc_labels <- tribble(
  ~"panel",
  "panel_1",
  "panel_2",
  "panel_3"
) |>
  add_column(
    x = 450, # x_and_y_pos$x_pos + (x_and_y_pos$x_pos * 0.05),
    y = 400, # x_and_y_pos$y_pos,
    label_name = LETTERS[1:3]
  )

arrow_data <- tibble(
  panel = c("panel_1", "panel_2"),
  x = rep(1460, times = 2),
  x_end = rep(1640, times = 2),
  y = rep(220, times = 2), # o.g was 425
  y_end = rep(220, times = 2)
)


method_plot <- rbind(panel_1, panel_2, panel_3) |>
  arrange(type) |> # this is required to make jitter work
  mutate(
    type = factor(type, levels = c("q_obs_line", "q_cc_line", "q_rp_line", "q_nat_line"))
  ) |>
  ggplot(aes(x = obs_precip, y = q, colour = type, fill = type)) +
  geom_line(show.legend = FALSE) +
  geom_jitter(height = 50, colour = "black", shape = 21, stroke = 0.1) +
  geom_text(
    data = abc_labels,
    aes(x = x, y = y, label = label_name),
    inherit.aes = FALSE,
    fontface = "bold",
    size = 3
  ) +
  geom_segment(
    data = arrow_data,
    aes(x = x, y = y, xend = x_end, yend = y_end),
    arrow = arrow(length = unit(6, "pt"), type = "closed", angle = 45),
    inherit.aes = FALSE,
    linewidth = 2,
    lineend = "butt",
    linejoin = "mitre"
  ) +
  coord_cartesian(
    xlim = c(400, 1400), # Set your original X data limits
    ylim = c(10, 450), # Set your original Y data limits
    clip = "off"
  ) +
  labs(
    x = "Precipitation",
    y = "Log-sinh Streamflow",
    colour = NULL,
    fill = NULL
  ) +
  scale_colour_manual(
    values = c("black", "#1b9e77", "#d95f02", "#7570b3"),
    labels = c(
      "Observed",
      bquote("With the Impact of Climate Change (" * Q[cc] * ")"),
      bquote("Only Climate Change Rainfall Shifts (" * Q[rp] * ")"),
      bquote("Without the Impact of Climate Change (" * Q[nat] * ")")
    )
  ) +
  scale_fill_manual(
    values = c("grey", "#1b9e77", "#d95f02", "#7570b3"),
    labels = c(
      "Observed",
      bquote("With the Impact of Climate Change (" * Q[cc] * ")"),
      bquote("Only Climate Change Rainfall Shifts (" * Q[rp] * ")"),
      bquote("Without the Impact of Climate Change (" * Q[nat] * ")")
    )
  ) +
  theme_bw() +
  theme(
    legend.position = "bottom",
    strip.background = element_blank(),
    strip.text = element_blank(),
    panel.spacing.x = unit(1, "cm"),
    legend.text = element_text(size = 6),
    axis.title = element_text(size = 8),
    axis.text = element_text(size = 6),
    legend.key.spacing.y = unit(0.25, "mm")
  ) +
  facet_wrap(~panel) +
  guides(
    colour = guide_legend(override.aes = list(size = 3), nrow = 2)
  )


method_plot


ggsave(
  file = "streamflow_generation_method.pdf",
  path = "./Figures/Main",
  plot = method_plot,
  device = "pdf",
  width = 180,
  height = 80,
  units = "mm"
)

# TODO:
# - Annotate in inkscape


# Fig 2 GCM variability --------------------------------------------------------

## Generating streamflow series
### Pick a nice one from the observed to base it off
flow_data <- read_csv(
  "Previous/Data/with_NA_yearly_data_CAMELS.csv",
  show_col_types = FALSE
)

### Gauge selected is 145101D
selected_flow_data <- flow_data |>
  filter(gauge == "145101D") |>
  select(year, q_mm) |>
  rename(
    streamflow = q_mm
  )


### Repeat streamflow column X times for each GCM and ensemble combination
pertubate_streamflow <- function(x, mean = 0, sd = 1) {
  x + rnorm(length(x), mean = mean, sd = sd)
}

generated_streamflow <- selected_flow_data |>
  mutate(
    `Ensemble 1` = pertubate_streamflow(streamflow, mean = 300, sd = 1),
    `Ensemble 2` = pertubate_streamflow(streamflow, mean = 150, sd = 1),
    `Ensemble 3` = pertubate_streamflow(streamflow, mean = 500, sd = 1),
  ) |>
  select(!streamflow) |>
  pivot_longer(
    cols = starts_with("Ensemble"),
    names_to = "ensemble",
    values_to = "streamflow"
  ) |>
  drop_na()


# Hard coded rbind() and rep() to number of ensembles.
GCM_generated_streamflow <- rbind(generated_streamflow, generated_streamflow, generated_streamflow) |>
  add_column(
    "GCM" = rep(c(1, 2, 3), each = 189)
  )

# Make the colours the same for each GCM (e.g., greens, purples and oranges)
## Repeat this 3 times
plot_ensemble <- function(GCM, colour, label_name, data) {
  data |>
    filter(GCM == {{ GCM }}) |>
    ggplot(aes(x = year, y = streamflow, colour = ensemble)) +
    geom_line() +
    geom_text(
      aes(x = x_pos, y = y_pos, label = label_name),
      data = make_label(x_pos = 1960, y_pos = 1600, label_name = label_name),
      inherit.aes = FALSE,
      fontface = "bold",
      size = 3
    ) +
    scale_colour_manual(values = {{ colour }}) +
    theme_bw() +
    labs(
      x = "Year",
      y = "Streamflow (mm)",
      colour = NULL
    ) +
    theme(
      legend.position = "inside",
      legend.position.inside = c(0.8, 0.83),
      legend.background = element_rect(colour = "black", linewidth = 0.1),
      legend.key.size = unit(0.2, "cm"),
      legend.text = element_text(size = 5),
      legend.margin = margin(1, 1, 1, 1, unit = "pt"),
      axis.text = element_text(size = 5)
    )
}

greens <- c("#99d8c9", "#238b45", "#00441b")
purples <- c("#bcbddc", "#6a51a3", "#3f007d")
oranges <- c("#fdae6b", "#d94801", "#7f2704")
all_colours <- c(greens[2], purples[2], oranges[2]) 


plots <- pmap(
  .l = list(
    c(1, 2, 3),
    list(greens, purples, oranges),
    LETTERS[1:3]
  ),
  .f = plot_ensemble,
  data = GCM_generated_streamflow
)


# Part 1 of  plot
part_1_plot <- (plots[[1]] / plots[[2]] / plots[[3]]) +
  plot_layout(axes = "collect", axis_titles = "collect")

# Part 2 of plot
part_2_plot <- GCM_generated_streamflow |>
  filter(GCM == 1) |>
  mutate(
    ensemble = str_replace(ensemble, "Ensemble", "GCM")
  ) |>
  mutate(
    ensemble = factor(
      ensemble,
      levels = c("GCM 3", "GCM 1", "GCM 2"),
      labels = c("GCM 1", "GCM 2", "GCM 3")
    )
  ) |>
  ggplot(aes(x = year, y = streamflow, colour = ensemble)) +
  geom_line() +
  geom_text(
    aes(x = x_pos, y = y_pos, label = label_name),
    data = make_label(x_pos = 1960, y_pos = 1600, label_name = "D"),
    inherit.aes = FALSE,
    fontface = "bold",
    size = 3
  ) +
  scale_colour_manual(values = all_colours) +
  theme_bw() +
  labs(
    x = "Year",
    y = "Streamflow (mm)",
    colour = NULL
  ) +
  theme(
    legend.position = "inside",
    legend.position.inside = c(0.83, 0.83),
    legend.background = element_rect(colour = "black", linewidth = 0.1),
    legend.key.size = unit(0.2, "cm"),
    legend.text = element_text(size = 5),
    legend.margin = margin(1, 1, 1, 1, unit = "pt"),
    axis.text = element_text(size = 5)
  )


# Part 3 of plot
## ens 1 is median
## ens 2 is lower
## ens 3 is upper
make_label <- function(x_pos, y_pos, label_name) {
  tibble(
    x_pos, y_pos, label_name
  ) 
}

part_3_plot <- GCM_generated_streamflow |>
  filter(GCM == 1) |>
  select(!GCM) |>
  mutate(
    ensemble = case_when(
      ensemble == "Ensemble 1" ~ "Median",
      ensemble == "Ensemble 2" ~ "Lower",
      ensemble == "Ensemble 3" ~ "Upper",
      .default = NA
    )
  ) |>
  pivot_wider(
    names_from = ensemble,
    values_from = streamflow
  ) |>
  add_column(
    test = "Median with Envelope"
  ) |>
  ggplot(aes(x = year, y = Median, ymin = Lower, ymax = Upper)) +
  geom_ribbon(aes(fill = test)) +
  geom_line(aes(colour = test)) +
  geom_text(
    aes(x = x_pos, y = y_pos, label = label_name),
    data = make_label(x_pos = 1960, y_pos = 1600, label_name = "E"),
    inherit.aes = FALSE,
    fontface = "bold",
    size = 3
    ) +
  theme_bw() +
  labs(
    x = "Year",
    y = "Streamflow (mm)",
    colour = NULL,
    fill = NULL
  ) +
  scale_fill_manual(
    values = "grey80"
  ) +
  scale_colour_manual(
    values = "black"
  ) +
  theme(
    legend.position = "inside",
    legend.position.inside = c(0.7, 0.9),
    legend.background = element_rect(colour = "black", linewidth = 0.1),
    legend.key.size = unit(0.2, "cm"),
    legend.text = element_text(size = 5),
    legend.margin = margin(1, 1, 1, 1, unit = "pt"),
    axis.text = element_text(size = 5)
  )


# Custom patchwork layout
design <- "
AS#V#
ASBVC
AS#V#
"


final_ensemble_method_plot <- wrap_plots(
  A = part_1_plot, # row 1, col 1
  B = part_2_plot, # row 2, col 2
  C = part_3_plot, # row 2, col 3
  S = plot_spacer(),
  V = plot_spacer(),
  design = design
) +
  plot_layout(
    widths = c(1, 0.1, 1, 0.05, 1)
  ) &
  theme(
    text = element_text(size = 7)
  )


ggsave(
  file = "GCM_ensemble_method.pdf",
  path = "./Figures/Main",
  plot = final_ensemble_method_plot,
  device = "pdf",
  width = 180,
  height = 100,
  units = "mm"
)

# TODO:
# - Annotate in inkscape