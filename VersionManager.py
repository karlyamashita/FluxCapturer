"""Edit current and historical releases in Versions.props."""
import re
import tkinter as tk
from tkinter import ttk, messagebox
from pathlib import Path
import xml.etree.ElementTree as ET

FILE = Path(__file__).resolve().parent / "Versions.props"

def main():
    tree = ET.parse(FILE)
    groups = tree.getroot().findall("PropertyGroup")
    group = groups[0]
    if len(groups) != 2 or any(g.findtext("Version") != group.findtext("Version") for g in groups):
        raise ValueError("Expected synchronized FC host and client version groups")
    extensions = tree.getroot().find("ProjectExtensions")
    if extensions is None:
        extensions = ET.SubElement(tree.getroot(), "ProjectExtensions")
    history = extensions.find("ReleaseHistory")
    if history is None:
        history = ET.SubElement(extensions, "ReleaseHistory")
    # Migrate the existing current release into the history on first save.
    current = group.findtext("Version") or "1.0.0"
    if not any(e.get("version") == current for e in history.findall("Release")):
        old = ET.SubElement(history, "Release", version=current)
        ET.SubElement(old, "Title").text = group.findtext("ReleaseTitle") or ""
        ET.SubElement(old, "Message").text = group.findtext("ReleaseMessage") or ""

    win = tk.Tk()
    win.title("Flux Capturer - Version Editor")
    win.geometry("850x510")
    win.minsize(700, 400)
    body = ttk.Frame(win, padding=16)
    body.pack(fill="both", expand=True)
    panes = ttk.Panedwindow(body, orient="horizontal")
    panes.pack(fill="both", expand=True)

    sidebar = ttk.Frame(panes, padding=(0, 0, 8, 0))
    panes.add(sidebar, weight=1)
    ttk.Label(sidebar, text="Version History", font=("Segoe UI", 11, "bold")).pack(anchor="w", pady=(0, 8))
    version_list = tk.Listbox(sidebar, exportselection=False, activestyle="none", width=22,
                              font=("Segoe UI", 10))
    version_list.pack(side="left", fill="both", expand=True)
    scroll = ttk.Scrollbar(sidebar, orient="vertical", command=version_list.yview)
    scroll.pack(side="right", fill="y")
    version_list.configure(yscrollcommand=scroll.set)

    editor = ttk.Frame(panes, padding=(12, 0, 0, 0))
    panes.add(editor, weight=3)
    ttk.Label(editor, text="Version (major.minor.patch)").pack(anchor="w")
    version = tk.StringVar()
    ttk.Entry(editor, textvariable=version).pack(fill="x", pady=(3, 12))
    ttk.Label(editor, text="Release title").pack(anchor="w")
    title = tk.StringVar()
    ttk.Entry(editor, textvariable=title).pack(fill="x", pady=(3, 12))
    ttk.Label(editor, text="Release message").pack(anchor="w")
    message = tk.Text(editor, wrap="word", height=11)
    message.pack(fill="both", expand=True, pady=(3, 12))
    ttk.Label(editor, text="Editing an older release does not change the current version.").pack(anchor="w", pady=(0, 8))
    active = [None]  # None indicates an unsaved new-release draft.
    displayed = []
    baseline = [None]
    mode = tk.StringVar()
    ttk.Label(editor, textvariable=mode).pack(anchor="w")

    def fields():
        return (version.get(), title.get(), message.get("1.0", "end-1c"))

    def remember_fields():
        baseline[0] = fields()

    def can_discard():
        return fields() == baseline[0] or messagebox.askyesno(
            "Unsaved changes", "Discard unsaved changes?", parent=win)

    def close():
        if can_discard():
            win.destroy()

    def releases():
        return {e.get("version"): e for e in history.findall("Release")}

    def refresh(select=None):
        displayed[:] = sorted(releases(), key=lambda v: tuple(map(int, v.split('.'))), reverse=True)
        version_list.delete(0, "end")
        for value in displayed:
            version_list.insert("end", value + ("  (current)" if value == current_version() else ""))
        key = select if select in displayed else (displayed[0] if displayed else None)
        if key is not None:
            idx = displayed.index(key)
            version_list.selection_set(idx)
            version_list.activate(idx)
            version_list.see(idx)
            load(key)

    def load(key):
        node = releases().get(key)
        if node is None:
            return
        active[0] = key
        version.set(key)
        title.set(node.findtext("Title") or "")
        message.delete("1.0", "end")
        message.insert("1.0", node.findtext("Message") or "")
        mode.set(f"Editing saved release {key}")
        remember_fields()

    def next_version():
        items = releases()
        if not items:
            return "1.0.0"
        # Start from the currently saved release, not whichever history row was selected.
        latest = current_version() if current_version() in items else max(
            items, key=lambda v: tuple(map(int, v.split("."))))
        major, minor, patch = map(int, latest.split("."))
        candidate = f"{major}.{minor}.{patch + 1}"
        while candidate in items:
            patch += 1
            candidate = f"{major}.{minor}.{patch + 1}"
        return candidate

    def new_draft():
        if not can_discard():
            return
        version_list.selection_clear(0, "end")
        active[0] = None
        version.set(next_version())
        title.set("")
        message.delete("1.0", "end")
        mode.set("New release (not saved)")
        remember_fields()

    def on_select(_event):
        indices = version_list.curselection()
        if not indices:
            return
        key = displayed[indices[0]]
        if key == active[0]:
            return
        if can_discard():
            load(key)
        else:
            version_list.selection_clear(0, "end")
            if active[0] in displayed:
                idx = displayed.index(active[0])
                version_list.selection_set(idx)
                version_list.activate(idx)

    def save():
        proposed = version.get().strip()
        if not re.fullmatch(r"\d+\.\d+\.\d+", proposed):
            messagebox.showerror("Invalid version", "Use major.minor.patch, such as 0.1.1")
            return
        items = releases()
        selected = active[0]
        if selected is None and proposed in items:
            messagebox.showerror("Existing version", "Select this version in the history list to edit it.")
            return
        if selected is not None and proposed != selected and proposed in items:
            messagebox.showerror("Duplicate version", "That version already exists.")
            return
        new_title = title.get().strip()
        new_message = message.get("1.0", "end-1c").strip()
        if selected is None:
            node = ET.SubElement(history, "Release", version=proposed)
            ET.SubElement(node, "Title").text = new_title
            ET.SubElement(node, "Message").text = new_message
            update_current(proposed, new_title, new_message)
        else:
            node = items[selected]
            node.set("version", proposed)
            for key, value in (("Title", new_title), ("Message", new_message)):
                el = node.find(key)
                if el is None:
                    el = ET.SubElement(node, key)
                el.text = value
            if selected == current_version():
                update_current(proposed, new_title, new_message)
        write_versions()
        refresh(proposed)
        messagebox.showinfo("Saved", f"Version {proposed} saved. Rebuild the host EXE and client DLL to embed changes.")

    def write_versions():
        ET.indent(tree, space="  ")
        temporary = FILE.with_suffix(".props.tmp")
        tree.write(temporary, encoding="utf-8", xml_declaration=True)
        temporary.replace(FILE)

    def current_version():
        return group.findtext("Version") or ""

    def update_current(v, t, m):
        values = dict(Version=v, AssemblyVersion=v+'.0', FileVersion=v+'.0', InformationalVersion=v,
                      ReleaseTitle=t, ReleaseMessage=m)
        for target in groups:
            for key, value in values.items():
                el = target.find(key)
                if el is None: el = ET.SubElement(target, key)
                el.text = value

    def delete_selected():
        selected = active[0]
        if selected is None or selected not in releases():
            messagebox.showinfo("Select a version", "Select a saved version in Version History to delete.")
            return
        if not can_discard():
            return
        items = releases()
        if len(items) == 1:
            messagebox.showwarning("Cannot delete", "The last remaining version cannot be deleted.")
            return
        is_current = selected == current_version()
        remaining = [v for v in items if v != selected]
        replacement = max(remaining, key=lambda v: tuple(map(int, v.split('.')))) if is_current else None
        detail = (f"\n\nThis is the current version. {replacement} will become the current version."
                  if is_current else "")
        if not messagebox.askyesno("Confirm deletion",
                                   f"Permanently delete version {selected} and its release notes?"
                                   f"{detail}\n\nThis cannot be undone.", icon="warning"):
            return
        history.remove(items[selected])
        if replacement is not None:
            node = items[replacement]
            update_current(replacement, node.findtext("Title") or "", node.findtext("Message") or "")
        write_versions()
        refresh(current_version())

    version_list.bind("<<ListboxSelect>>", on_select)
    buttons = ttk.Frame(body)
    buttons.pack(fill="x", pady=(12, 0))
    ttk.Button(buttons, text="New", command=new_draft).pack(side="left")
    ttk.Button(buttons, text="Save", command=save).pack(side="left", padx=(8, 0))
    ttk.Button(buttons, text="Delete", command=delete_selected).pack(side="left", padx=(8, 0))
    ttk.Button(buttons, text="Close", command=close).pack(side="right")
    refresh(current)
    win.protocol("WM_DELETE_WINDOW", close)
    win.mainloop()

if __name__ == '__main__': main()
