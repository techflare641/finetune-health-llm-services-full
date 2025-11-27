import re


def clean_value(number):
    try:
        return int(number)
    except:
        try:
            return float(number)
        except:
            pass
    return number if number else ""


def clean_dict(dic):
    return {key: clean_value(value) for key, value in dic.items()}


def clean_export_data(list_of_dict):
    return [clean_dict(dic) for dic in list_of_dict]


def set_viewbox_from_dimensions(svg):
    # Extract width and height
    width_match = re.search(r'width="([^"]*)"', svg)
    height_match = re.search(r'height="([^"]*)"', svg)

    # Ensure both width and height are found
    if width_match and height_match:
        width, height = width_match.group(1), height_match.group(1)

        # Attempt to convert width and height to integers for viewBox
        # This step handles units (like px) by ignoring non-digit characters
        try:
            width = int("".join(filter(str.isdigit, width)))
            height = int("".join(filter(str.isdigit, height)))
            new_viewbox = f'viewBox="0 0 {width} {height}"'

            # Check if viewBox is not exists, to replace it
            if 'viewBox="' not in svg:
                # Insert viewBox attribute
                svg = re.sub(
                    r"(<svg\b[^>]*)(>)", r"\1 " + new_viewbox + r"\2", svg, count=1
                )
            new_height = height - 150 if height > 400 else height
            svg = re.sub(
                r'(<svg[^>]*\bheight=")[^"]*(")',
                "\g<1>" + f"{new_height}px" + r"\g<2>",
                svg,
                count=1,
            )
        except ValueError:
            pass
    svg = re.sub(
        r'(<svg[^>]*\bwidth=")[^"]*(")', "\g<1>" + "100%" + r"\g<2>", svg, count=1
    )
    svg = svg.replace("<defs></defs>", "")
    return svg


def clean_visualization(viz):
    # remove unnecessary styles
    viz = re.sub(r"<style.*?>.*?</style>", "", viz, flags=re.DOTALL)
    # remove background for non-labeled text
    viz = viz.replace(
        '<span class="spark-nlp-display-others" style="background-color: white">',
        '<span class="spark-nlp-display-others">',
    )
    if "<svg " in viz:
        viz = set_viewbox_from_dimensions(viz)
    return f'<div class="visualization">{viz}</div>'
