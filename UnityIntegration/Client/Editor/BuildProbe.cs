using UnityEditor;
using UnityEditor.SceneManagement;
using UnityEngine;

public static class BuildProbe
{
    public static void Build()
    {
        var scene = EditorSceneManager.NewScene(NewSceneSetup.EmptyScene);
        new GameObject("Probe").AddComponent<Probe>();

        if (!EditorSceneManager.SaveScene(scene, "Assets/Probe.unity"))
        {
            throw new System.Exception("Save failed");
        }

        PlayerSettings.runInBackground = true;
        PlayerSettings.displayResolutionDialog = ResolutionDialogSetting.Disabled;

        string error = BuildPipeline.BuildPlayer(new[] { "Assets/Probe.unity" },
            "Player/Probe.exe", BuildTarget.StandaloneWindows64, BuildOptions.None);

        if (!string.IsNullOrEmpty(error))
        {
            throw new System.Exception(error);
        }
    }
}
