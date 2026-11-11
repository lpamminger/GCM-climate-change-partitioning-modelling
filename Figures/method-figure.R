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
    x = 450, #x_and_y_pos$x_pos + (x_and_y_pos$x_pos * 0.05),
    y = 400,#x_and_y_pos$y_pos,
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
    xlim = c(400, 1400),  # Set your original X data limits
    ylim = c(10, 450),    # Set your original Y data limits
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
      bquote("With the Impact of Climate Change ("*Q[cc]*")"),
      bquote("Only Climate Change Rainfall Shifts ("*Q[rp]*")"),
      bquote("Without the Impact of Climate Change ("*Q[nat]*")")
    )
  ) +
  scale_fill_manual(
    values = c("grey", "#1b9e77", "#d95f02", "#7570b3"),
    labels = c(
      "Observed",
      bquote("With the Impact of Climate Change ("*Q[cc]*")"),
      bquote("Only Climate Change Rainfall Shifts ("*Q[rp]*")"),
      bquote("Without the Impact of Climate Change ("*Q[nat]*")")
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



