cmake_minimum_required(VERSION 3.21)
project(udp_bridge)

find_package(ament_cmake REQUIRED)
find_package(bitbots_cargo REQUIRED)

# Message types are resolved at runtime by name, but r2r can only handle types
# whose packages are listed here. Add the package of every bridged topic type.
r2r_cargo(
  rcl
  rcl_action
  rcl_interfaces
  bitbots_msgs
  diagnostic_msgs
  game_controller_hsl_interfaces
  geometry_msgs
  nav_msgs
  std_msgs)

execute_process(
  COMMAND cargo metadata --no-deps --format-version=1
  WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
  OUTPUT_VARIABLE CARGO_METADATA_JSON
  OUTPUT_STRIP_TRAILING_WHITESPACE)
string(JSON CARGO_TARGET_DIR GET "${CARGO_METADATA_JSON}" target_directory)

install(PROGRAMS ${CARGO_TARGET_DIR}/colcon/sender ${CARGO_TARGET_DIR}/colcon/receiver
        DESTINATION lib/${PROJECT_NAME})

install(DIRECTORY launch DESTINATION share/${PROJECT_NAME})
install(DIRECTORY config DESTINATION share/${PROJECT_NAME})

ament_package()
