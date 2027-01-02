How an LLM Works, From the Inside
---

A hands-on Jupyter tutorial that uses a transformer for classification: a tweet goes in, and one of three sentiment classes (negative, neutral or positive) comes out. The transformer is built tiny and from scratch in PyTorch, trained on real tweets from [`tweet_eval`](https://huggingface.co/datasets/cardiffnlp/tweet_eval), and has three parts: an embedding (words to vectors), a model (two transformer blocks where words exchange information) and an output head (vectors to three scores). The notebook builds each layer while following tweets such as "not good movie" from raw text to a prediction; [LLM_EXPLAINED.md](LLM_EXPLAINED.md) explains every layer, its inputs, outputs, formula and parameter count.

```bash
# Open in Colab:
# https://colab.research.google.com/github/kolodkin/samples/blob/main/llm-model-layers-tutorial/notebook.ipynb

# Or run locally:
jupyter lab llm-model-layers-tutorial/notebook.ipynb
```
