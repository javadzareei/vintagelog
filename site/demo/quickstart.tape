# Regenerate from the repository root with VHS (https://github.com/charmbracelet/vhs):
#   vhs docs/demo/quickstart.tape
# It needs the tool installed (pip install vintagelog) and writes docs/demo/quickstart.gif.
Output docs/demo/quickstart.gif

Set Shell "bash"
Set FontSize 15
Set Width 1280
Set Height 600
Set Padding 20
Set Framerate 12
Set TypingSpeed 35ms
Set Theme "Builtin Dark"

Hide
Type "export PS1='$ ' && clear"
Enter
Show

Type "vintagelog verify --store examples/quickstart-store"
Enter
Sleep 1500ms
Type "# What did demo.index say on Nov 5, as known at 13:00 that day?"
Enter
Type "vintagelog asof --store examples/quickstart-store --series demo.index --at 2026-11-05T13:00:00Z | jq '{value, revises}'"
Enter
Sleep 2500ms
Type "# The same question a day later, after the provider revised it"
Enter
Type "vintagelog asof --store examples/quickstart-store --series demo.index --at 2026-11-06T13:00:00Z | jq '{value, revises}'"
Enter
Sleep 7s
